/*-------------------------------------------------------------------------
 * fdw_join_counts.c
 *    Backend-local join sizing experiment (spec 19 section 6.5).
 *
 * Scalar counts and a small dimension, or two composite projections
 * for shadow use only. Never open a scan in the planner.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/stratnum.h"
#include "access/xact.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/planner.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "parser/parse_relation.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#include "lakehouse_fdw.h"

#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
#include "optimizer/extendplan.h"
#endif

/* Match the integer diagnostic limits, plus a cap before filtering. */
#define MAX_FACT_GROUPS 10001
#define MAX_BUILD_KEYS 4096
#define MAX_DIM_ROWS 100000

typedef struct CountEntry
{
	int64		key[2];
	int64		frequency;
} CountEntry;

typedef struct DimensionRow
{
	int64		key;
	int64		value;
} DimensionRow;

struct LakehouseJoinCounts
{
	MemoryContext context;
	MemoryContextCallback cleanup;
	Oid			role;
	Oid			relid;
	uint32		relhash;
	bool		reusable;
	bool		composite;
	bool		shadow_capture;
	char	   *uuid;
	char	   *pin;
	AttrNumber	key;
	AttrNumber	filter;
	AttrNumber	selector;
	uint64		generation;
	HTAB	   *groups;
	int64		live;
	int64		nulls;
	DimensionRow *rows;
	PgDatalakeFilteredKey *triples;
	int			nnull_selectors;
	int			used;
	bool		overflow;
	char	   *prefix;
};

enum
{
	JOIN_COUNTS_OFF,
	JOIN_COUNTS_SHADOW,
	JOIN_COUNTS_ESTIMATE
};

static int	count_mode = JOIN_COUNTS_OFF;
static bool session_counts;
static bool capture;
static LakehouseJoinCounts *pending;
static bool retained;
static LakehouseJoinCounts *fact;
static LakehouseJoinCounts *dimension;

/* The two transient scalar captures can never supply a live estimate. */
static LakehouseJoinCounts *observed_fact;
static LakehouseJoinCounts *observed_dimension;

/* Only explicit shadow refreshes use these transaction-local slots. */
static LakehouseJoinCounts *joint[2];
static uint64 collecting_generation;
static uint64 generation;
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
static const struct config_enum_entry count_modes[] = {
	{"off", JOIN_COUNTS_OFF, false},
	{"shadow", JOIN_COUNTS_SHADOW, false},
	{"estimate", JOIN_COUNTS_ESTIMATE, false},
	{NULL, 0, false}
};
static bool reader_shadow;
static joinrel_setup_hook_type previous_hook;
static planner_shutdown_hook_type previous_shutdown;
static int	counts_id;

/* Never inherit diagnostics from configuration files, roles or databases. */
static bool
check_count_mode(int *value, void **extra, GucSource source)
{
	if (*value == JOIN_COUNTS_SHADOW && source != PGC_S_SESSION)
	{
		GUC_check_errdetail("Shadow observation requires an explicit session setting.");
		return false;
	}
	return true;
}

/*
 * DECLARE and CLOSE can see the same mode even though a cursor consumed
 * its batches with capture disabled or under another mode.  Disqualify
 * the pending summary on the first change, even if a RESET follows.
 */
static void
assign_count_mode(int value, void *extra)
{
	if (pending && value != count_mode)
		pending->overflow = true;
}

static void
assign_capture(bool value, void *extra)
{
	if (pending && !value)
		pending->overflow = true;
}
#endif

/*
 * Both scans require a UUID and positive snapshot pin. refresh_distinct
 * holds ShareUpdateExclusiveLock until transaction end. Fence even local
 * DDL, and invalidate both sides on changes to shared server bindings.
 */
static void
binding_changed(Datum arg, int cacheid, uint32 hashvalue)
{
	/*
	 * Keep the broad fence during collection. For completed counts only, a
	 * nonzero RELOID hash can rule out both inputs. A reset (zero), collision
	 * or any other watched cache still invalidates the pair.
	 */
	collecting_generation++;
	for (int i = 0; i < 2; i++)
		if (joint[i] && cacheid == RELOID && joint[i]->relhash == hashvalue)
			joint[i]->overflow = true;
	/* Keep diagnostic-only invalidation out of the live estimate cache. */
	if (cacheid == RELOID && hashvalue != 0)
	{
		if (observed_fact && observed_fact->relhash == hashvalue)
			observed_fact->overflow = true;
		if (observed_dimension && observed_dimension->relhash == hashvalue)
			observed_dimension->overflow = true;
	}
	if (cacheid == RELOID && hashvalue != 0 &&
		(!fact || fact->relhash != hashvalue) &&
		(!dimension || dimension->relhash != hashvalue))
		return;
	generation++;
}

static void
forget_counts(void *ptr)
{
	for (int i = 0; i < 2; i++)
		if (joint[i] == ptr)
			joint[i] = NULL;
	if (observed_fact == ptr)
		observed_fact = NULL;
	if (observed_dimension == ptr)
		observed_dimension = NULL;
	if (pending == ptr)
		pending = NULL;
	if (fact == ptr)
		fact = NULL;
	if (dimension == ptr)
		dimension = NULL;
}

/* Session retention must be explicitly requested on this connection. */
static bool
check_session_counts(bool *value, void **extra, GucSource source)
{
	return !*value || source == PGC_S_SESSION;
}

/* The reset callbacks clear the two slots. Never mix refresh epochs. */
static void
drop_retained(void)
{
	if (retained)
	{
		retained = false;
		MemoryContextDelete(fact->context);
		MemoryContextDelete(dimension->context);
	}
}

static void
assign_session_counts(bool value, void *extra)
{
	if (!value)
	{
		drop_retained();
		if (pending)
			pending->reusable = false;
		if (fact)
			fact->reusable = false;
		if (dimension)
			dimension->reusable = false;
	}
}

/*
 * Only a successful commit can move a complete pair out of transaction
 * storage. The contexts contain copied values, never relation references
 * or scan handles. Do no catalog lookups or allocation at commit.
 */
static void
counts_xact(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PREPARE)
		drop_retained();
	if (event != XACT_EVENT_COMMIT || !session_counts || !fact || !dimension)
		return;
	if (!fact->reusable || !dimension->reusable || fact->relid == dimension->relid ||
		fact->generation != generation || dimension->generation != generation)
	{
		drop_retained();
		return;
	}
	if (!retained)
	{
		MemoryContextSetParent(fact->context, TopMemoryContext);
		MemoryContextSetParent(dimension->context, TopMemoryContext);
		retained = true;
	}
}

static bool
counts_context(void)
{
	return IsTransactionBlock() && !IsSubTransaction() && superuser();
}

static bool
counts_allowed(void)
{
	return count_mode != JOIN_COUNTS_OFF && counts_context();
}

static LakehouseJoinCounts *
counts_create(Relation rel, int ncols, bool composite)
{
	LakehouseJoinCounts *c;
	MemoryContext context;
	MemoryContext old;
	HASHCTL		ctl = {0};

	context = AllocSetContextCreate(CurrentMemoryContext, "lakehouse join counts", ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(context);
	c = palloc0_object(LakehouseJoinCounts);
	c->context = context;
	c->cleanup.func = forget_counts;
	c->cleanup.arg = c;
	MemoryContextRegisterResetCallback(c->context, &c->cleanup);

	c->generation = collecting_generation;
	c->role = GetUserId();
	c->reusable = session_counts && c->role == GetAuthenticatedUserId();
	c->relid = RelationGetRelid(rel);
	c->relhash = GetSysCacheHashValue1(RELOID, ObjectIdGetDatum(c->relid));
	c->composite = composite;
	if (composite && ncols == 3)
		c->triples = palloc_array(PgDatalakeFilteredKey, PG_DATALAKE_FILTERED_LIMIT);
	else if (ncols == 2 && !composite)
	{
		c->rows = palloc_array(DimensionRow, MAX_DIM_ROWS);
	}
	else
	{
		ctl.keysize = composite ? 2 * sizeof(int64) : sizeof(int64);
		ctl.entrysize = sizeof(CountEntry);
		ctl.hcxt = context;
		c->groups = hash_create("fact key counts", MAX_FACT_GROUPS, &ctl,
								HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	MemoryContextSwitchTo(old);
	return c;
}

LakehouseJoinCounts *
lakehouse_counts_start(Relation rel, int ncols)
{
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
	if ((ncols == 2 || ncols == 3) && count_mode == JOIN_COUNTS_SHADOW && counts_context())
	{
		/*
		 * Replace before binding. Failed or oversized refreshes must not
		 * leave older counts for that relation in use.
		 */
		for (int i = 0; i < 2; i++)
			if (joint[i] && joint[i]->relid == RelationGetRelid(rel))
				MemoryContextDelete(joint[i]->context);
		if (joint[0] && joint[1])
		{
			MemoryContextDelete(joint[0]->context);
			MemoryContextDelete(joint[1]->context);
		}
		return counts_create(rel, ncols, true);
	}
#endif
	if (ncols > 2 || count_mode != JOIN_COUNTS_ESTIMATE || !counts_context())
		return NULL;
	drop_retained();
	return counts_create(rel, ncols, false);
}

/* Fence option lookup as well as execution against binding changes. */
uint64
lakehouse_capture_generation(void)
{
	return collecting_generation;
}

/*
 * One tentative summary across all cursors. Keep it under the executor
 * until a serial scan has consumed every task. Never evict a committed
 * pair just because a cursor opened or a partial batch was fetched.
 */
void
lakehouse_capture_begin(ForeignScanState *node, LakehouseExecState *state, uint64 before)
{
	ForeignScan *scan = (ForeignScan *) node->ss.ps.plan;
	PlannedStmt *stmt = node->ss.ps.state->es_plannedstmt;
	Relation	rel = node->ss.ss_currentRelation;
	int			n = state->row.ncolumns;
	Form_pg_attribute attrs[2] = {NULL, NULL};
	LakehouseJoinCounts *c;
	MemoryContext old;
	int64		snapshot;

	if (!capture || pending || !counts_allowed() || GetUserId() != GetAuthenticatedUserId() ||
		state->parallel || scan->scan.plan.parallel_aware ||
		stmt->commandType != CMD_SELECT || list_length(stmt->rtable) != 1 ||
		stmt->hasModifyingCTE || stmt->dependsOnRole || rel->rd_rel->relrowsecurity ||
		OidIsValid(scan->checkAsUser) || scan->scan.plan.qual ||
		scan->fdw_exprs || scan->fdw_recheck_quals || state->rte_selector ||
		state->predicate_json || (scan->fdw_private && strVal(linitial(scan->fdw_private))[0]) ||
		n < 1 || n > 2 || !state->opts.read_binding.expected_table_uuid ||
		!state->opts.snapshot_id)
		return;
	snapshot = pg_datalake_scan_snapshot_id(state->session);
	if (snapshot <= 0 || snapshot != pg_strtoint64(state->opts.snapshot_id) ||
		!SearchSysCacheExists2(USERMAPPINGUSERSERVER, ObjectIdGetDatum(GetUserId()),
							   ObjectIdGetDatum(GetForeignTable(RelationGetRelid(rel))->serverid)))
		return;
	for (int i = 0; i < n; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(rel), state->row.attnos[i]);

		if (attr->attgenerated || (attr->atttypid != INT2OID &&
								   attr->atttypid != INT4OID && attr->atttypid != INT8OID))
			return;
		attrs[i] = attr;
	}
	if (before != collecting_generation)
		return;
	old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
	c = counts_create(rel, n, false);
	c->shadow_capture = count_mode == JOIN_COUNTS_SHADOW;
	if (c->shadow_capture)
		c->reusable = false;
	MemoryContextSwitchTo(old);
	if (lakehouse_counts_bind(c, state->session, attrs[0], attrs[1], NULL))
		pending = state->capture = c;
	else
		MemoryContextDelete(c->context);
}

void
lakehouse_capture_batch(LakehouseExecState *state)
{
	LakehouseJoinCounts *c = state->capture;

	if (c->overflow)
		return;
	if (state->rescan_calls || state->source.batch.n_cols != state->row.ncolumns ||
		state->source.batch.live_count > (uint64) (PG_INT64_MAX - c->live))
	{
		c->overflow = true;
		return;
	}

	/*
	 * The counts come from the integers of the live rows. A live value that
	 * does not fit the column's type fails the scan, so no counts are kept.
	 */
	for (int i = 0; i < state->row.ncolumns; i++)
	{
		if (!lakehouse_batch_is_integer(&state->source.batch.cols[i]))
		{
			c->overflow = true;
			return;
		}
	}
	c->live += state->source.batch.live_count;
	lakehouse_counts_add(c, &state->source.batch);
}

static bool
counts_complete(LakehouseJoinCounts *c)
{
	return !c->overflow && c->generation == collecting_generation &&
		(!c->groups || hash_get_num_entries(c->groups) + (c->nulls > 0) <= MAX_FACT_GROUPS);
}

void
lakehouse_capture_end(LakehouseExecState *state)
{
	LakehouseJoinCounts *c = state->capture;

	state->capture = NULL;
	pending = NULL;
	if (!state->capture_eof || state->shared || state->rescan_calls ||
		state->source.opens.files != state->source.tasks || state->source.opens.groups_pruned ||
		state->source.opens.page_rows_skipped || state->join.top_rows_skipped ||
		state->join.membership != NULL ||
		!capture || !counts_allowed() || c->role != GetUserId() ||
		c->shadow_capture != (count_mode == JOIN_COUNTS_SHADOW) ||
		!counts_complete(c))
		return;
	if (!c->shadow_capture)
		drop_retained();
	lakehouse_counts_finish(c, c->live, state->opts.read_binding.expected_table_uuid,
							state->opts.snapshot_id);
}

/*
 * Resolve each name in the scan's pinned schema. A physical field ID
 * needs only one lookup: neither the pin nor the attribute mapping may
 * change between this refresh and use of the counts.
 */
static int64
physical_field(ScanSession *session, Form_pg_attribute attr)
{
	uint64		n = pg_datalake_scan_field_count(session);
	int64		id = 0;

	for (uint64 i = 0; i < n; i++)
	{
		const char *name = pg_datalake_scan_field_name(session, i);

		if (name && strcmp(NameStr(attr->attname), name) == 0)
		{
			if (id != 0)
				return 0;
			id = pg_datalake_scan_field_id(session, i);
			if (id <= 0)
				return 0;
		}
	}
	return id;
}

bool
lakehouse_counts_bind(LakehouseJoinCounts *c, ScanSession *session,
					  Form_pg_attribute key, Form_pg_attribute filter, Form_pg_attribute selector)
{
	int64		key_id = physical_field(session, key);
	int64		filter_id = filter ? physical_field(session, filter) : 0;

	if (c->triples)
	{
		int64		selector_id = physical_field(session, selector);

		if (selector_id <= 0 || selector_id == key_id || selector_id == filter_id)
			return false;
		c->selector = selector->attnum;
	}
	c->key = key->attnum;
	if (filter)
		c->filter = filter->attnum;
	return key_id > 0 && (!filter || (filter_id > 0 && key_id != filter_id));
}

/*
 * Count the rows of one batch. `narrow` says which of its columns hold 32-bit
 * integers.
 */
static pg_always_inline void
counts_add_rows(LakehouseJoinCounts *c, const PgDatalakeRowBatch *batch,
				bool narrow0, bool narrow1, bool narrow2)
{
	const PgDatalakeBatchColumn *cols = batch->cols;

	for (uint64 j = 0; !c->overflow && j < batch->live_count; j++)
	{
		uint32		r = batch->live_idx[j];
		int64		key;

		/* Charge all live rows, even when strict equality rules out a NULL. */
		if (c->triples && c->used + c->nulls >= PG_DATALAKE_FILTERED_LIMIT)
		{
			c->overflow = true;
			break;
		}
		if (cols[0].nulls[r] || (c->composite && cols[1].nulls[r]) ||
			(c->triples && cols[2].nulls[r]))
		{
			/*
			 * A selected NULL key survives an anti join. Store only its
			 * selector at the other end of the same bounded allocation. used
			 * + nulls above guarantees the two ends cannot cross.
			 */
			if (c->triples && !cols[2].nulls[r])
				c->triples[PG_DATALAKE_FILTERED_LIMIT - ++c->nnull_selectors].selector =
					lakehouse_batch_integer(&cols[2], narrow2, r);
			c->nulls++;
			continue;
		}
		key = lakehouse_batch_integer(&cols[0], narrow0, r);
		if (c->triples)
		{
			PgDatalakeFilteredKey *row = &c->triples[c->used++];

			row->first = key;
			row->second = lakehouse_batch_integer(&cols[1], narrow1, r);
			row->selector = lakehouse_batch_integer(&cols[2], narrow2, r);
		}
		else if (c->groups)
		{
			bool		found;
			int64		pair[2] = {key, c->composite ? lakehouse_batch_integer(&cols[1], narrow1, r) : 0};
			CountEntry *entry = hash_search(c->groups, pair, HASH_ENTER, &found);

			if (!found)
				entry->frequency = 0;
			entry->frequency++;
			c->overflow = hash_get_num_entries(c->groups) > MAX_FACT_GROUPS;
		}
		else if (!cols[1].nulls[r])
		{
			if (c->used == MAX_DIM_ROWS)
				c->overflow = true;
			else
				c->rows[c->used++] = (DimensionRow)
			{
				key, lakehouse_batch_integer(&cols[1], narrow1, r)
			};
		}
	}
}

/*
 * Both collectors validate the integer batch layout before calling. A batch
 * of 64-bit columns only takes a loop of its own, compiled for that width.
 */
void
lakehouse_counts_add(LakehouseJoinCounts *c, const PgDatalakeRowBatch *batch)
{
	bool		narrow[3] = {false, false, false};

	for (int i = 0; i < lengthof(narrow) && i < batch->n_cols; i++)
		narrow[i] = batch->cols[i].kind == LAKE_BATCH_INT32;
	if (narrow[0] || narrow[1] || narrow[2])
		counts_add_rows(c, batch, narrow[0], narrow[1], narrow[2]);
	else
		counts_add_rows(c, batch, false, false, false);
}

/* Serialize once. Scalar counts still need the filtered build keys. */
static char *
fact_prefix(LakehouseJoinCounts *c, int64 live)
{
	StringInfoData buf;
	HASH_SEQ_STATUS seq;
	CountEntry *entry;
	const char *separator = "";

	initStringInfo(&buf);
	if (c->composite)
		appendStringInfo(&buf, "{\"rows\":" INT64_FORMAT ",\"groups\":[", live);
	else
		appendStringInfo(&buf, "{\"fact_rows\":" INT64_FORMAT ",\"complete_counts\":[", live);
	hash_seq_init(&seq, c->groups);
	while ((entry = hash_seq_search(&seq)) != NULL)
	{
		if (c->composite)
			appendStringInfo(&buf, "%s[[" INT64_FORMAT "," INT64_FORMAT "]," INT64_FORMAT "]",
							 separator, entry->key[0], entry->key[1], entry->frequency);
		else
			appendStringInfo(&buf, "%s[" INT64_FORMAT "," INT64_FORMAT "]", separator, entry->key[0], entry->frequency);
		separator = ",";
	}
	if (c->nulls)
		appendStringInfo(&buf, "%s[null," INT64_FORMAT "]", separator, c->nulls);
	appendStringInfoString(&buf, c->composite ? "]}" : "],\"build_keys\":[");
	return buf.data;
}

void
lakehouse_counts_finish(LakehouseJoinCounts *c, int64 live, const char *uuid, const char *pin)
{
	LakehouseJoinCounts **slot = c->groups ? &fact : &dimension;
	MemoryContext old;

	if (c->shadow_capture)
		slot = c->groups ? &observed_fact : &observed_dimension;
	else if (c->composite)
	{
		c->reusable = false;
		slot = joint[0] ? &joint[1] : &joint[0];
	}
	if (*slot)
		MemoryContextDelete((*slot)->context);
	if (!counts_complete(c) || (c->triples && c->used + c->nulls != live))
		return;
	c->generation = generation;
	if (c->reusable)
	{
		c->uuid = MemoryContextStrdup(c->context, uuid);
		c->pin = MemoryContextStrdup(c->context, pin);
	}
	if (c->groups)
	{
		old = MemoryContextSwitchTo(c->context);
		c->prefix = fact_prefix(c, live);
		hash_destroy(c->groups);
		c->groups = NULL;
		MemoryContextSwitchTo(old);
	}
	MemoryContextSetParent(c->context, TopTransactionContext);
	*slot = c;
}

#if LAKEHOUSE_PG_HAS_PATH_STRATEGY

/*
 * Recheck the two pins under the new query's relation locks. The
 * invalidation counter also covers changed attributes and mappings.
 */
static bool
matches_pin(LakehouseJoinCounts *c)
{
	ForeignTable *table = GetForeignTable(c->relid);
	ForeignServer *server = GetForeignServer(table->serverid);
	bool		pin = false;
	bool		uuid = false;

	foreach_node(DefElem, option, table->options)
		if (strcmp(option->defname, "snapshot_id") == 0)
		pin = strcmp(defGetString(option), c->pin) == 0;
	foreach_node(DefElem, option, server->options)
		if (strcmp(option->defname, "expected_table_uuid") == 0)
		uuid = strcmp(defGetString(option), c->uuid) == 0;
	return pin && uuid;
}

static bool
matches_input(PlannerInfo *root, RelOptInfo *rel, LakehouseJoinCounts *c)
{
	RangeTblEntry *rte = root->simple_rte_array[rel->relid];

	if (rte->rtekind != RTE_RELATION || rte->relid != c->relid ||
		rte->relkind != RELKIND_FOREIGN_TABLE || !rte->inFromCl ||
		rte->inh || rte->lateral || rte->tablesample || rte->securityQuals ||
		rel->lateral_relids || !rte->perminfoindex ||
		OidIsValid(getRTEPermissionInfo(root->parse->rteperminfos, rte)->checkAsUser))
		return false;
	if (lakehouse_rte_snapshot(rte) != NULL)
		return false;
	return !c->overflow && GetUserId() == c->role && c->generation == generation &&
		(c->composite || c->shadow_capture || !retained || matches_pin(c));
}

static bool
matches_column(Node *node, Index relid, AttrNumber attnum)
{
	Var		   *var;

	if (!IsA(node, Var))
		return false;
	var = (Var *) node;
	return (Index) var->varno == relid && var->varattno == attnum &&
		!var->varlevelsup && !var->varnullingrels;
}

static OpExpr *
integer_equality(RestrictInfo *ri)
{
	OpExpr	   *op;
	Oid			left,
				right;

	if (ri->security_level || ri->pseudoconstant || !IsA(ri->clause, OpExpr))
		return NULL;
	op = (OpExpr *) ri->clause;
	if (list_length(op->args) != 2)
		return NULL;
	left = exprType(linitial(op->args));
	right = exprType(lsecond(op->args));
	if (op->opno != get_opfamily_member(INTEGER_BTREE_FAM_OID, left, right, BTEqualStrategyNumber))
		return NULL;
	return op;
}

static bool
matches_equality(RestrictInfo *ri, Index f, AttrNumber fk, Index d, AttrNumber dk)
{
	OpExpr	   *eq = integer_equality(ri);
	Node	   *a;
	Node	   *b;

	if (!eq)
		return false;
	a = linitial(eq->args);
	b = lsecond(eq->args);
	return (matches_column(a, f, fk) && matches_column(b, d, dk)) ||
		(matches_column(b, f, fk) && matches_column(a, d, dk));
}

/* Accept one strict integer comparison with a literal, in either order. */
static bool
filter_value(RelOptInfo *rel, AttrNumber column, int64 *value)
{
	OpExpr	   *filter;
	Node	   *a;
	Node	   *b;
	Const	   *constant;

	if (list_length(rel->baserestrictinfo) != 1)
		return false;
	filter = integer_equality(linitial_node(RestrictInfo, rel->baserestrictinfo));
	if (!filter)
		return false;
	a = linitial(filter->args);
	b = lsecond(filter->args);
	if (IsA(a, Const))
	{
		a = lsecond(filter->args);
		b = linitial(filter->args);
	}
	if (!matches_column(a, rel->relid, column) || !IsA(b, Const))
		return false;
	constant = (Const *) b;
	if (constant->constisnull)
		return false;
	switch (constant->consttype)
	{
		case INT2OID:
			*value = DatumGetInt16(constant->constvalue);
			break;
		case INT4OID:
			*value = DatumGetInt32(constant->constvalue);
			break;
		case INT8OID:
			*value = DatumGetInt64(constant->constvalue);
			break;
		default:
			return false;
	}

	return true;
}

/*
 * In the two shadow slots, filter names the second key. Both keys must
 * match in refresh order, regardless of clause order.
 */
static bool
matches_pair(List *clauses, Index f, Index d)
{
	bool		first = false;
	bool		second = false;

	foreach_node(RestrictInfo, ri, clauses)
	{
		if (matches_equality(ri, f, joint[0]->key, d, joint[1]->key))
			first = true;
		else if (matches_equality(ri, f, joint[0]->filter, d, joint[1]->filter))
			second = true;
	}
	return first && second;
}

/*
 * Wait for setrefs and other planner dependencies before adding our
 * cache guard. Mark a plan that is otherwise independent of the role, so
 * that it may attach runtime bounds beside any table. Another one may do so
 * only without row security. Keep no pointers into the refresh context.
 */
static void
finish_counts(PlannerGlobal *glob, Query *parse, const char *query_string,
			  PlannedStmt *stmt)
{
	Oid		   *role = GetPlannerGlobalExtensionState(glob, counts_id);

	if (previous_shutdown)
		previous_shutdown(glob, parse, query_string, stmt);
	if (!role)
		return;
	if (!glob->dependsOnRole && !stmt->dependsOnRole)
		stmt->extension_state = lappend(stmt->extension_state,
										makeDefElem(pstrdup(LAKEHOUSE_JOIN_COUNTS),
													(Node *) list_make1_oid(*role), -1));
	stmt->dependsOnRole = true;
	glob->dependsOnRole = true;
}

/* Only the outer side is preserved by EXISTS / NOT EXISTS. */
static void
observe_membership(JoinType kind, LakehouseJoinCounts *left, int64 lv,
				   LakehouseJoinCounts *right, int64 rv, double host)
{
	KeyOverlap	stats;
	uint64		selected = 0;

	if (!pg_datalake_shadow_overlap(left->triples, left->used, lv,
									right->triples, right->used, rv, &stats))
		return;
	for (int i = 0; i < left->used; i++)
		selected += left->triples[i].selector == lv;
	for (int i = 0; i < left->nnull_selectors; i++)
		selected += left->triples[PG_DATALAKE_FILTERED_LIMIT - 1 - i].selector == lv;
	elog(DEBUG1, "membership shadow %s rows=" UINT64_FORMAT " shared_keys=" UINT64_FORMAT " host=%.17g",
		 kind == JOIN_SEMI ? "semi" : "anti",
		 kind == JOIN_SEMI ? stats.matching_left : selected - stats.matching_left,
		 stats.shared_keys, host);
}

static void
size_join(PlannerInfo *root, RelOptInfo *join, RelOptInfo *outer, RelOptInfo *inner,
		  SpecialJoinInfo *sjinfo, List *clauses)
{
	RelOptInfo *f = outer;
	RelOptInfo *d = inner;
	bool		composite;
	LakehouseJoinCounts *lhs;
	LakehouseJoinCounts *rhs;
	int64		value;
	int			selected = 0;
	StringInfoData input;
	double		estimate;
	Query	   *q = root->parse;
	bool		membership = sjinfo->jointype == JOIN_SEMI || sjinfo->jointype == JOIN_ANTI;

	if (previous_hook)
		previous_hook(root, join, outer, inner, sjinfo, clauses);

	composite = count_mode == JOIN_COUNTS_SHADOW && list_length(clauses) == 2;
	if (composite)
	{
		lhs = joint[0];
		rhs = joint[1];
	}
	else if (count_mode == JOIN_COUNTS_SHADOW && (observed_fact || observed_dimension))
	{
		/* Never fill a missing side from a previously retained pair. */
		lhs = observed_fact;
		rhs = observed_dimension;
	}
	else
	{
		lhs = fact;
		rhs = dimension;
	}

	/*
	 * Decline if another plugin has taken over our finalization hook. An anti
	 * join has its own outer-join relid in all_query_rels.
	 */
	if (count_mode == JOIN_COUNTS_OFF || planner_shutdown_hook != finish_counts ||
		!lhs || !rhs || !counts_context() ||
		join->reloptkind != RELOPT_JOINREL ||
		(sjinfo->jointype != JOIN_INNER && !(membership && composite)) ||
		f->reloptkind != RELOPT_BASEREL || d->reloptkind != RELOPT_BASEREL ||
		lhs->relid == rhs->relid || root->query_level != 1 ||
		q->commandType != CMD_SELECT || q->hasRowSecurity || (q->hasSubLinks && !membership) ||
		q->cteList || q->rowMarks || root->glob->boundParams ||
		!bms_equal(join->relids, membership ? root->all_query_rels : root->all_baserels) ||
		list_length(q->rtable) > (root->group_rtindex ? 4 : 3))
		return;
	foreach_node(RangeTblEntry, rte, q->rtable)
	{
		/* Ordinary GROUP BY adds a grouping step, not another join input. */
		if (rte->rtekind == RTE_GROUP && q->groupClause && !q->groupingSets)
			continue;
		if (membership && rte->rtekind == RTE_JOIN && rte->jointype == sjinfo->jointype)
			continue;
		if (rte->rtekind != RTE_RELATION &&
			(rte->rtekind != RTE_JOIN || rte->jointype != JOIN_INNER))
			return;
	}
	if (root->simple_rte_array[inner->relid]->relid == lhs->relid)
	{
		f = inner;
		d = outer;
	}
	if (!matches_input(root, f, lhs) || !matches_input(root, d, rhs) ||
		contain_volatile_functions((Node *) q))
		return;
	if (composite)
	{
		if (membership && (!lhs->triples || !rhs->triples ||
						   !bms_equal(outer->relids, sjinfo->min_lefthand) ||
						   !bms_equal(inner->relids, sjinfo->min_righthand)))
			return;
		if (!matches_pair(clauses, f->relid, d->relid))
			return;
		if (lhs->triples || rhs->triples)
		{
			int64		left_value;
			int64		right_value;

			if (!lhs->triples || !rhs->triples ||
				!filter_value(f, lhs->selector, &left_value) ||
				!filter_value(d, rhs->selector, &right_value))
				return;
			if (membership)
			{
				if (lhs->generation == generation && rhs->generation == generation)
				{
					if (f == outer)
						observe_membership(sjinfo->jointype, lhs, left_value, rhs, right_value, join->rows);
					else
						observe_membership(sjinfo->jointype, rhs, right_value, lhs, left_value, join->rows);
				}
				return;
			}
			estimate = pg_datalake_shadow_filtered_join(lhs->triples, lhs->used, left_value,
														rhs->triples, rhs->used, right_value);
			goto report;
		}
		if (f->baserestrictinfo || d->baserestrictinfo)
			return;
		initStringInfo(&input);
		appendStringInfo(&input, "{\"left\":%s,\"right\":%s}", lhs->prefix, rhs->prefix);
		goto estimate_pairs;
	}
	if (f->baserestrictinfo || list_length(clauses) != 1 ||
		!matches_equality(linitial_node(RestrictInfo, clauses), f->relid, lhs->key,
						  d->relid, rhs->key) ||
		!filter_value(d, rhs->filter, &value))
		return;

	initStringInfo(&input);
	appendStringInfoString(&input, lhs->prefix);
	for (int i = 0; i < rhs->used; i++)
	{
		DimensionRow *row = &rhs->rows[i];

		if (row->value != value)
			continue;
		if (++selected > MAX_BUILD_KEYS)
		{
			pfree(input.data);
			return;
		}
		appendStringInfo(&input, "%s" INT64_FORMAT, selected == 1 ? "" : ",", row->key);
	}
	appendStringInfoString(&input, "]}");
estimate_pairs:
	estimate = pg_datalake_shadow_integer_join(input.data);
	pfree(input.data);
report:
	if (estimate >= 0 && lhs->generation == generation && rhs->generation == generation)
	{
		Oid		   *role;

		/*
		 * Observation consumes the same complete counts. Leave both the
		 * estimate and the role-dependent plan state untouched. An integer
		 * rounding to 2^53 or above need not have survived float8 exactly.
		 */
		if (count_mode != JOIN_COUNTS_ESTIMATE)
		{
			if (estimate < 9007199254740992.0)
				elog(DEBUG1, "join shadow host=%.17g lower=%.0f upper=%.0f",
					 join->rows, estimate, estimate);
			return;
		}
		role = MemoryContextAlloc(GetMemoryChunkContext(root->glob), sizeof(Oid));

		*role = GetUserId();
		SetPlannerGlobalExtensionState(root->glob, counts_id, role);
		join->rows = clamp_row_est(estimate);
	}
}

#endif

bool
lakehouse_reader_shadow_active(void)
{
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
	return reader_shadow && superuser() && !InSecurityRestrictedOperation() &&
		GetUserId() == GetAuthenticatedUserId();
#else
	return false;
#endif
}

void
lakehouse_join_counts_init(void)
{
#if !LAKEHOUSE_PG_HAS_PATH_STRATEGY

	/*
	 * This major has no planner extension state to carry an estimate's cache
	 * guard: the estimates and their capture stay off, with no setting.
	 */
	(void) check_session_counts;
	(void) assign_session_counts;
	(void) counts_xact;
	(void) binding_changed;
#else
	DefineCustomEnumVariable("lakehouse.join_count_mode",
							 "Observe or size eligible integer joins before grouping.",
							 "Shadow only logs at DEBUG1. Estimate is compatible with runtime join-key pruning. Refresh both summaries after input relation changes.",
							 &count_mode, JOIN_COUNTS_OFF, count_modes, PGC_SUSET,
							 GUC_NOT_WHILE_SEC_REST, check_count_mode, assign_count_mode, NULL);
	DefineCustomBoolVariable("lakehouse.reader_shadow",
							 "Report eligible Arrow scan and CTE work at DEBUG1.",
							 "Observation only. Requires an explicit session setting.",
							 &reader_shadow, false, PGC_SUSET, GUC_DISALLOW_IN_FILE | GUC_NOT_WHILE_SEC_REST,
							 check_session_counts, NULL, NULL);
	DefineCustomBoolVariable("lakehouse.join_count_session",
							 "Keep a committed join count pair for later transactions in this backend.",
							 "Set before both refreshes. Turn off to discard the pair.",
							 &session_counts, false, PGC_SUSET, GUC_DISALLOW_IN_FILE | GUC_NOT_WHILE_SEC_REST,
							 check_session_counts, assign_session_counts, NULL);
	DefineCustomBoolVariable("lakehouse.join_count_capture",
							 "Collect join counts during complete serial foreign scans.",
							 "Use one integer column for fact counts or two for a key and filter in table order.",
							 &capture, false, PGC_SUSET, GUC_DISALLOW_IN_FILE | GUC_NOT_WHILE_SEC_REST,
							 check_session_counts, assign_capture, NULL);
	RegisterXactCallback(counts_xact, NULL);
	CacheRegisterSyscacheCallback(ATTNUM, binding_changed, (Datum) 0);
	CacheRegisterSyscacheCallback(RELOID, binding_changed, (Datum) 0);
	CacheRegisterSyscacheCallback(FOREIGNTABLEREL, binding_changed, (Datum) 0);
	CacheRegisterSyscacheCallback(FOREIGNSERVEROID, binding_changed, (Datum) 0);
	CacheRegisterSyscacheCallback(FOREIGNDATAWRAPPEROID, binding_changed, (Datum) 0);
	CacheRegisterSyscacheCallback(USERMAPPINGOID, binding_changed, (Datum) 0);
	counts_id = GetPlannerExtensionId(LAKEHOUSE_JOIN_COUNTS);
	previous_shutdown = planner_shutdown_hook;
	planner_shutdown_hook = finish_counts;
	previous_hook = joinrel_setup_hook;
	joinrel_setup_hook = size_join;
#endif
}

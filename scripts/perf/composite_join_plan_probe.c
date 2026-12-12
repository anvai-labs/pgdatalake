/*
 * Benchmark-only join cardinality control. Load in an isolated replay
 * cluster and supply sorted aliases and independently measured row counts
 * for a single pinned statement. The serving planner never loads this module.
 */
#include "postgres.h"

#include <math.h>
#include "catalog/pg_class_d.h"

#include "fmgr.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "parser/parsetree.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"

PG_MODULE_MAGIC;
void		_PG_init(void);

static joinrel_setup_hook_type prior_hook;
static char *card_rows;
static bool trace_rows;

static int
compare_alias(const void *a, const void *b)
{
	return strcmp(*((const char *const *) a), *((const char *const *) b));
}

static void
measure_join(PlannerInfo *root, RelOptInfo *rel, RelOptInfo *outer,
			 RelOptInfo *inner, SpecialJoinInfo *sjinfo, List *clauses)
{
	char	  **aliases;
	StringInfoData key;
	int			count = bms_num_members(rel->relids);
	int			i = 0;
	int			member = -1;
	const char *rule;

	if (prior_hook)
		prior_hook(root, rel, outer, inner, sjinfo, clauses);

	if (sjinfo->jointype != JOIN_INNER || count < 2 ||
		(!trace_rows && (!card_rows || !*card_rows)))
		return;

	aliases = palloc_array(char *, count);
	while ((member = bms_next_member(rel->relids, member)) >= 0)
	{
		RangeTblEntry *rte;

		if (member <= 0 || member >= root->simple_rel_array_size)
			return;
		rte = planner_rt_fetch(member, root);
		if (!rte || rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_FOREIGN_TABLE)
			return;
		aliases[i++] = rte->eref->aliasname;
	}
	qsort(aliases, count, sizeof(char *), compare_alias);
	initStringInfo(&key);
	for (i = 0; i < count; i++)
		appendStringInfo(&key, "%s%s", i ? "," : "", aliases[i]);
	if (trace_rows)
		elog(NOTICE, "cardprobe rows %s %.17g", key.data, rel->rows);

	for (rule = card_rows; rule && *rule;)
	{
		const char *end = strchr(rule, ';');
		const char *equals = strchr(rule, '=');

		if (equals && (!end || equals < end) && equals - rule == key.len &&
			strncmp(key.data, rule, key.len) == 0)
		{
			char	   *value_end;
			double		rows = strtod(equals + 1, &value_end);

			if (value_end != equals + 1 && (end ? value_end == end : !*value_end) &&
				isfinite(rows) && rows >= 0 && rows < 1e16)
				rel->rows = clamp_row_est(rows);
			break;
		}
		rule = end ? end + 1 : NULL;
	}
}

void
_PG_init(void)
{
	DefineCustomStringVariable("cardprobe.rows", "Benchmark input only.", NULL,
							   &card_rows, "", PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("cardprobe.trace", "Report estimated join rows.", NULL,
							 &trace_rows, false, PGC_SUSET, 0, NULL, NULL, NULL);
	prior_hook = joinrel_setup_hook;
	joinrel_setup_hook = measure_join;
}

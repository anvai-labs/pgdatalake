/*-------------------------------------------------------------------------
 *
 * scan_report.c
 *	  What one lakehouse scan reports about itself, in one vocabulary for
 *	  both table faces (see scan_report.h).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "commands/explain.h"
#include "utils/json.h"

#include "membership_filter.h"
#include "scan_report.h"

void
lakehouse_scan_report_explain_counts(const LakehouseScanReport *report,
									 ExplainState *es)
{
	if (report->counts_rescans)
		ExplainPropertyUInteger("Iceberg rescan calls", NULL, report->rescan_calls, es);
	if (es->analyze && report->mask.examined > 0)
	{
		ExplainPropertyUInteger("Iceberg Arrow mask rows examined", NULL, report->mask.examined, es);
		ExplainPropertyUInteger("Iceberg Arrow mask rows rejected", NULL, report->mask.rejected, es);
	}
	if (report->counts_row_groups)
	{
		ExplainPropertyUInteger("Iceberg row groups examined", NULL, report->row_groups_examined, es);
		ExplainPropertyUInteger("Iceberg row groups pruned", NULL, report->row_groups_pruned, es);
		if (report->page_rows_skipped > 0)
			ExplainPropertyUInteger("Iceberg rows skipped by page", NULL, report->page_rows_skipped, es);
		if (report->decode_rows_skipped > 0)
			ExplainPropertyUInteger("Iceberg rows skipped by filter columns", NULL,
									report->decode_rows_skipped, es);
	}
}

void
lakehouse_scan_report_explain_join(const LakehouseScanReport *report,
								   ExplainState *es)
{
	if (report->top)
	{
		ExplainPropertyBool("Iceberg top N cutoff", report->top_cutoff, es);
		ExplainPropertyBool("Iceberg top N best files first", report->top_ordered, es);
		ExplainPropertyUInteger("Iceberg files skipped by top N", NULL,
								report->top_files_skipped, es);
		ExplainPropertyUInteger("Iceberg rows skipped by top N", NULL,
								report->top_rows_skipped, es);
	}
	if (report->membership)
	{
		static const char *const reasons[] = {
			[PgDatalakeReductionDecline_None] = "none",
			[PgDatalakeReductionDecline_ColumnType] = "column type",
			[PgDatalakeReductionDecline_NullKey] = "NULL key",
			[PgDatalakeReductionDecline_NullValue] = "NULL value",
			[PgDatalakeReductionDecline_FewRows] = "few rows",
			[PgDatalakeReductionDecline_Gaps] = "gaps",
			[PgDatalakeReductionDecline_NoMemory] = "no memory",
			[PgDatalakeReductionDecline_NoSaving] = "no saving",
		};
		const PgDatalakeReduction *r = &report->reduction;

		ExplainPropertyUInteger("Iceberg membership rows read", NULL, r->live, es);
		ExplainPropertyUInteger("Iceberg membership rows kept", NULL, r->emitted, es);
		ExplainPropertyUInteger("Iceberg membership batches reduced", NULL, r->batches_reduced, es);
		ExplainPropertyUInteger("Iceberg membership batches declined", NULL, r->batches_declined, es);
		ExplainPropertyText("Iceberg membership first decline", reasons[r->first_decline], es);
		ExplainPropertyUInteger("Iceberg membership peak scratch", "B", r->peak_scratch_bytes, es);
	}
	if (!report->join)
		return;
	ExplainPropertyBool("Iceberg retried empty bound probe",
						report->join_empty_probe_retried, es);
	ExplainPropertyUInteger("Iceberg observed join keys", NULL, report->join_keys_observed, es);
	ExplainPropertyBool("Iceberg completed join bound", report->join_bound_completed, es);
	if (report->counts_join_projection_checks)
		ExplainPropertyUInteger("Iceberg sparse projection checks", NULL, report->join_projection_checks, es);
	ExplainPropertyUInteger("Iceberg files skipped by join", NULL, report->join_files_skipped, es);
}

void
lakehouse_scan_report_explain_plan(const LakehouseScanReport *report,
								   ExplainState *es)
{
	ExplainPropertyInteger("Iceberg files examined", NULL, (int64) report->files_examined, es);
	if (report->files_pruned > 0)
		ExplainPropertyInteger("Iceberg files pruned", NULL, (int64) report->files_pruned, es);
	ExplainPropertyInteger("Iceberg scan tasks", NULL, (int64) report->tasks, es);

	/*
	 * Only a run's own: a plain EXPLAIN opens its scan apart from the run it
	 * describes, which may find another answer.  The age is a time, so TIMING
	 * OFF leaves it out.
	 */
	if (es->analyze && report->table_answer != TableAnswerNone)
	{
		bool		fetched = report->table_answer == TableAnswerFetched;

		ExplainPropertyText("Iceberg table answer",
							fetched ? "fetched" :
							report->table_answer == TableAnswerPlanned ? "planned" : "cached", es);
		if (es->timing && !fetched)
			ExplainPropertyUInteger("Iceberg table answer age", "ms", report->table_answer_age_ms, es);
	}
}

char *
lakehouse_scan_report_projection(TupleDesc desc, const List *projection_attrs)
{
	StringInfoData text;
	int			projected = 0;

	initStringInfo(&text);
	if (projection_attrs == NIL)
	{
		for (int i = 0; i < desc->natts; i++)
		{
			if (!TupleDescAttr(desc, i)->attisdropped)
				projected++;
		}
		appendStringInfo(&text, "(all columns) (%d column%s)", projected, projected == 1 ? "" : "s");
		return text.data;
	}
	appendStringInfoChar(&text, '[');
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);

		if (attr->attisdropped || !list_member_int(projection_attrs, i + 1))
			continue;
		if (projected > 0)
			appendStringInfoChar(&text, ',');
		escape_json(&text, NameStr(attr->attname));
		projected++;
	}
	appendStringInfo(&text, "] (%d column%s)", projected, projected == 1 ? "" : "s");
	return text.data;
}

void
lakehouse_scan_report_source(LakehouseScanReport *report,
							 const LakehouseBatchSource *source)
{
	report->tasks = source->tasks;
	report->mask = lakehouse_batch_source_mask(source);
	report->files_opened = source->opens.files;
	report->opened_bytes = source->opens.bytes;
	report->row_groups_examined = source->opens.groups;
	report->row_groups_pruned = source->opens.groups_pruned;
	report->page_rows_skipped = source->opens.page_rows_skipped;
	/* A scan that a LIMIT stopped still has its file open. */
	report->decode_rows_skipped = source->decode_rows_skipped +
		pg_datalake_rows_decode_rows_skipped(source->rows);
	if (source->session != NULL)
	{
		uint64		before = pg_datalake_scan_files_before_pruning(source->session);
		uint64		after = pg_datalake_scan_files_after_pruning(source->session);

		report->files_examined = before;
		report->files_pruned = after < before ? before - after : 0;
		report->queue = pg_datalake_scan_file_open_stats(source->session);
		report->table_answer = pg_datalake_scan_table_answer(source->session,
															 &report->table_answer_age_ms);
	}
}

void
lakehouse_scan_report_join(LakehouseScanReport *report,
						   const LakehouseJoinFilter *filter, bool retried)
{
	if (filter->top != NULL)
	{
		report->top = true;
		report->top_files_skipped = filter->join_files_skipped;
		report->top_rows_skipped = filter->top_rows_skipped;
		report->top_cutoff = filter->top_cutoff_installed;
		report->top_ordered = filter->top_ordered;
	}
	if (filter->membership != NULL && filter->membership->used)
	{
		report->membership = true;
		report->reduction = filter->membership->total;
	}
	if (filter->join_deps == NIL)
		return;
	report->join = true;
	report->join_keys_observed = filter->observed_build_keys;
	report->join_build_completed = filter->build_completed;
	report->join_bound_completed = filter->join_bound_active;
	report->join_bound_before_probe = filter->bound_before_probe;
	report->join_files_skipped = filter->join_files_skipped;
	report->join_empty_probe_retried = retried;
}

void
lakehouse_scan_report_columns(LakehouseScanReport *report, TupleDesc desc,
							  const int *slot_index)
{
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);

		if (slot_index[i] < 0)
			continue;
		if (attr->attlen > 0)
			report->fixed_width_fields++;
		else
			report->variable_width_fields++;
		if (!attr->attnotnull)
			report->nullable_fields++;
	}
}

static const char *
json_bool(bool value)
{
	return value ? "true" : "false";
}

static const char *
window_mode_name(int mode)
{
	switch (mode)
	{
		case PG_DATALAKE_WINDOW_BULK:
			return "bulk";
		case PG_DATALAKE_WINDOW_BUDGETED:
			return "budgeted";
		case PG_DATALAKE_WINDOW_AUTO:
			return "auto";
		case PG_DATALAKE_WINDOW_ON:
			return "on";
		default:
			return "off";
	}
}

void
lakehouse_scan_report_json(const LakehouseScanReport *report, const Plan *plan,
						   StringInfo json)
{
	const FileOpenStats *queue = &report->queue;
	const LakehouseReadPolicy *policy = &report->policy;

	appendStringInfo(json,
					 "{\"node\":%d,\"face\":\"%s\",\"projected_fields\":%d,\"estimated_width_bytes\":%d,"
					 "\"estimated_rows_per_scan\":%.17g",
					 plan->plan_node_id, report->face,
					 report->fixed_width_fields + report->variable_width_fields,
					 plan->plan_width, plan->plan_rows);
	if (report->counts_rescans)
		appendStringInfo(json, ",\"rescan_calls\":" UINT64_FORMAT, report->rescan_calls);
	appendStringInfo(json,
					 ",\"file_open_queue\":{\"waves\":" UINT64_FORMAT ",\"peak_wave_files\":" UINT64_FORMAT
					 ",\"lookahead_started\":" UINT64_FORMAT ",\"lookahead_reused\":" UINT64_FORMAT
					 ",\"lookahead_deferred\":" UINT64_FORMAT ",\"lookahead_discarded\":" UINT64_FORMAT
					 ",\"lookahead_buffered\":" UINT64_FORMAT "}",
					 queue->waves, queue->peak_wave_files, queue->lookahead_started,
					 queue->lookahead_reused, queue->lookahead_deferred,
					 queue->lookahead_discarded, queue->lookahead_buffered);
	appendStringInfo(json,
					 ",\"projection\":{\"fixed_width_fields\":%d,\"variable_width_fields\":%d,\"nullable_fields\":%d}",
					 report->fixed_width_fields, report->variable_width_fields, report->nullable_fields);
	appendStringInfo(json,
					 ",\"policy\":{\"read_window\":\"%s\",\"parallel_small_ranges\":%s,"
					 "\"cache\":%s,\"join_key_pruning\":%s,\"top_n_pruning\":%s,\"membership_reduction\":%s,\"rowgroup_pruning\":%s,\"read_coalescing\":%s}",
					 window_mode_name(policy->window_mode), json_bool(policy->parallel_ranges),
					 json_bool(policy->cache_enabled), json_bool(policy->join_pruning),
					 json_bool(policy->top_n_pruning), json_bool(policy->membership_reduction),
					 json_bool(policy->rowgroup_pruning), json_bool(policy->read_coalescing));
	appendStringInfo(json,
					 ",\"files\":{\"opened_manifest_bytes\":" UINT64_FORMAT ",\"tasks\":" UINT64_FORMAT
					 ",\"opened\":" UINT64_FORMAT ",\"join_skipped\":" UINT64_FORMAT ",\"top_n_skipped\":" UINT64_FORMAT "}"
					 ",\"groups\":{\"examined\":" UINT64_FORMAT ",\"pruned\":" UINT64_FORMAT "}"
					 ",\"file_open\":{\"requested\":%d,\"peak_grant\":%d,\"waits\":" UINT64_FORMAT "}",
					 report->opened_bytes, report->tasks, report->files_opened, report->join_files_skipped,
					 report->top_files_skipped,
					 report->row_groups_examined, report->row_groups_pruned,
					 report->file_open.requested, report->file_open.peak_grant, report->file_open.waits);
	if (report->join)
		appendStringInfo(json,
						 ",\"join_bound\":{\"complete\":%s,\"active\":%s,\"before_first_pull\":%s,"
						 "\"empty_probe_retried\":%s,\"observed_nonnull_keys\":" UINT64_FORMAT "}}",
						 json_bool(report->join_build_completed), json_bool(report->join_bound_completed),
						 !report->join_build_completed ? "null" : json_bool(report->join_bound_before_probe),
						 json_bool(report->join_empty_probe_retried), report->join_keys_observed);
	else
		appendStringInfoString(json, ",\"join_bound\":null}");
}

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
#include "commands/explain_format.h"
#include "utils/json.h"

#include "scan_report.h"

void
lakehouse_scan_report_explain_counts(const LakehouseScanReport *report,
									 ExplainState *es)
{
	if (report->counts_rescans)
		ExplainPropertyUInteger("Iceberg rescan calls", NULL, report->rescan_calls, es);
	if (report->counts_row_groups)
	{
		ExplainPropertyUInteger("Iceberg row groups examined", NULL, report->row_groups_examined, es);
		ExplainPropertyUInteger("Iceberg row groups pruned", NULL, report->row_groups_pruned, es);
	}
}

void
lakehouse_scan_report_explain_join(const LakehouseScanReport *report,
								   ExplainState *es)
{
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

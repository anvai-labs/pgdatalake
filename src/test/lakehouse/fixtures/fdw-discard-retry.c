/* Fail the next discards of a write session, then use the real one. */
#include "postgres.h"

#include "fmgr.h"

extern int64 __real_pg_datalake_write_discard_from(void *ws, uint32 from,
												   char *err, size_t len);
extern int64 __wrap_pg_datalake_write_discard_from(void *ws, uint32 from,
												   char *err, size_t len);

static int	faults = 0;

/* Arm that many failures and return how many of the last ones are unused. */
PG_FUNCTION_INFO_V1(fail_discards);
PGDLLEXPORT Datum
fail_discards(PG_FUNCTION_ARGS)
{
	int			unused = faults;

	faults = PG_GETARG_INT32(0);
	PG_RETURN_INT32(unused);
}

int64
__wrap_pg_datalake_write_discard_from(void *ws, uint32 from, char *err, size_t len)
{
	if (faults > 0)
	{
		faults--;
		strlcpy(err, "injected discard failure", len);
		return -1;
	}
	return __real_pg_datalake_write_discard_from(ws, from, err, len);
}

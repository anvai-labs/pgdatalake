/*-------------------------------------------------------------------------
 * fdw_pair_stats.c
 *    Incremental work of a same-key unequal-value self join (spec 19 §5).
 *
 * For key k let n count rows, m count non-NULL values and f(v) count
 * occurrences of v. Compare n² rows and emit m² - sum(f(v)²) ordered
 * pairs. Count over the entire stream: sampling distinct keys alone can
 * miss the single hot key that dominates this quadratic cost.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "common/hashfn.h"
#include "utils/hsearch.h"

#include "lakehouse_fdw.h"

#define PAIR_LIMIT 32768
#define PAIR_LANES 3
#define PAIR_BUCKETS 32768

typedef struct KeyCount
{
	uint64		rank;
	int64		rows;
	int64		valid;
} KeyCount;

typedef struct ValueCount
{
	uint64		rank;
	int64		value;
	int64		count;
} ValueCount;

typedef struct PairLane
{
	int64		rows[PAIR_BUCKETS];
	int64		valid[PAIR_BUCKETS];
	int64		joint[PAIR_BUCKETS];
} PairLane;

typedef struct PairSample
{
	int			groups;
	double		rows;
	double		work;
	double		valid;
	double		eligible;
	double		pairs;
	double		largest;
	bool		overflow;
} PairSample;

struct LakehousePairStats
{
	PairSample	sample;
	HTAB	   *keys;
	HTAB	   *values;
	PairLane   *lanes;
	double		comparisons;
	double		pairs;
	int64		rows;
};

LakehousePairStats *
lakehouse_pair_init(void)
{
	LakehousePairStats *stats = palloc0_object(LakehousePairStats);
	HASHCTL		ctl = {0};

	ctl.hcxt = CurrentMemoryContext;
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(KeyCount);
	stats->keys = hash_create("lakehouse pair keys", 256, &ctl,
							  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.keysize = offsetof(ValueCount, count);
	ctl.entrysize = sizeof(ValueCount);
	stats->values = hash_create("lakehouse pair values", 256, &ctl,
								HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	return stats;
}

/*
 * Each 16-bit slice supplies a bucket and a sign. Squaring and summing
 * the signed counts estimates the second frequency moment. The cross
 * terms from unrelated identities cancel in expectation under random
 * signs. Use separate domains for keys and (key,value) pairs.
 */
static inline void
pair_sketch(PairLane *lanes, uint64 rank, int64 rows, int64 valid,
			int64 value, int64 count)
{
	uint64		hash = count ? murmurhash64(hash_combine64(rank, (uint64) value)) : 0;

	for (int i = 0; i < PAIR_LANES; i++)
	{
		int			bucket = rank & (PAIR_BUCKETS - 1);

		if (rows)
		{
			lanes[i].rows[bucket] += (rank & PAIR_BUCKETS) ? -rows : rows;
			lanes[i].valid[bucket] += (rank & PAIR_BUCKETS) ? -valid : valid;
		}
		if (count)
			lanes[i].joint[hash & (PAIR_BUCKETS - 1)] += (hash & PAIR_BUCKETS) ? -count : count;
		rank >>= 16;
		hash >>= 16;
	}
}

/* Migrate both frequency tables, including the row crossing the limit. */
static void
pair_promote(LakehousePairStats *stats)
{
	HASH_SEQ_STATUS scan;
	KeyCount   *key;
	ValueCount *value;

	stats->lanes = palloc0_array(PairLane, PAIR_LANES);
	hash_seq_init(&scan, stats->keys);
	while ((key = hash_seq_search(&scan)) != NULL)
		pair_sketch(stats->lanes, key->rank, key->rows, key->valid, 0, 0);
	hash_seq_init(&scan, stats->values);
	while ((value = hash_seq_search(&scan)) != NULL)
		pair_sketch(stats->lanes, value->rank, 0, 0, value->value, value->count);
	hash_destroy(stats->keys);
	hash_destroy(stats->values);
	stats->keys = stats->values = NULL;
}

void
lakehouse_pair_add(LakehousePairStats *stats, uint64 rank, int64 value, bool isnull)
{
	KeyCount   *key;
	bool		found;

	stats->rows++;
	if (stats->lanes)
	{
		pair_sketch(stats->lanes, rank, 1, !isnull, value, !isnull);
		return;
	}
	key = hash_search(stats->keys, &rank, HASH_ENTER, &found);
	if (!found)
		key->rows = key->valid = 0;
	stats->comparisons += 2.0 * key->rows + 1;
	key->rows++;
	if (!isnull)
	{
		ValueCount	lookup = {rank, value, 0};
		ValueCount *freq = hash_search(stats->values, &lookup, HASH_ENTER, &found);

		if (!found)
			freq->count = 0;
		/* New row pairs with each earlier unequal row in both directions. */
		stats->pairs += 2.0 * (key->valid - freq->count);
		key->valid++;
		freq->count++;
	}
	if (hash_get_num_entries(stats->keys) > PAIR_LIMIT ||
		hash_get_num_entries(stats->values) > PAIR_LIMIT)
		pair_promote(stats);
}

static double
pair_moment(const int64 *counts)
{
	double		sum = 0;

	for (int i = 0; i < PAIR_BUCKETS; i++)
		sum += (double) counts[i] * counts[i];
	return sum;
}

/* Decline noisy differences instead of interpreting them as near zero. */
static bool
pair_consensus(double *estimates, double *out)
{
	double		low = Min(estimates[0], Min(estimates[1], estimates[2]));
	double		high = Max(estimates[0], Max(estimates[1], estimates[2]));

	*out = estimates[0] + estimates[1] + estimates[2] - low - high;
	return low > 0 && high - low <= 0.20 * *out;
}

/*
 * Fold only final bottom-k keys. Each new frequency pairs with all prior
 * frequencies in both directions. Never use a truncated histogram.
 */
void
lakehouse_pair_sample(LakehousePairStats *stats, int64 rows, const int64 *counts, int used)
{
	PairSample *sample = &stats->sample;
	double		m = 0;
	double		work = (double) rows * rows;

	if (!stats->lanes || sample->overflow)
		return;
	if (used < 0)
	{
		sample->overflow = true;
		return;
	}
	for (int i = 0; i < used; i++)
	{
		sample->pairs += 2.0 * m * counts[i];
		m += counts[i];
	}
	sample->groups++;
	sample->rows += rows;
	sample->work += work;
	sample->valid += m * m;
	sample->eligible += m * (m - 1);
	sample->largest = Max(sample->largest, work);
}

/*
 * Near cancellation, estimate the small residual directly. Require the
 * sample to reproduce both full-stream moments in every lane. This screens
 * for skew but cannot guarantee that rare unequal values were sampled.
 */
static bool
pair_residual(LakehousePairStats *stats, double *work, double *valid,
			  double *output, double *pairs)
{
	PairSample *sample = &stats->sample;
	double		scale;

	if (sample->overflow || sample->eligible <= 0 ||
		sample->largest > 0.05 * sample->work ||
		sample->pairs > 0.05 * sample->valid)
		return false;
	scale = stats->rows / sample->rows;
	for (int i = 0; i < PAIR_LANES; i++)
		if (fabs(output[i]) > 0.05 * valid[i] ||
			fabs(sample->work * scale - work[i]) > 0.05 * work[i] ||
			fabs(sample->valid * scale - valid[i]) > 0.05 * valid[i])
			return false;

	/* Zero successes in a sample do not prove an empty join. */
	*pairs = scale * (sample->pairs > 0 ? sample->pairs :
					  0.5 * sample->eligible / sample->groups);
	return true;
}

bool
lakehouse_pair_finish(LakehousePairStats *stats, double *comparisons, double *pairs)
{
	double		work[PAIR_LANES];
	double		output[PAIR_LANES];
	double		valid[PAIR_LANES];
	bool		cancellation = false;

	if (!stats->lanes)
	{
		*comparisons = stats->comparisons;
		*pairs = stats->pairs;
		return true;
	}
	for (int i = 0; i < PAIR_LANES; i++)
	{
		PairLane   *lane = &stats->lanes[i];

		work[i] = pair_moment(lane->rows);
		valid[i] = pair_moment(lane->valid);
		output[i] = valid[i] - pair_moment(lane->joint);
		if (output[i] <= 0.05 * valid[i])
			cancellation = true;
	}
	if (!pair_consensus(work, comparisons))
		return false;
	if (cancellation)
	{
		if (!pair_residual(stats, work, valid, output, pairs))
			return false;
	}
	else if (!pair_consensus(output, pairs))
		return false;
	*comparisons = Max(*comparisons, (double) stats->rows);
	*pairs = Min(*pairs, *comparisons - stats->rows);
	return *pairs > 0;
}

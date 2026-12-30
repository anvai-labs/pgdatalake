# Reader cache settings in seconds

Use four independent ages on the preloaded fork. Start with the defaults
unless you know which requests the workload can safely skip. Zero asks
for a fresh check or lookup in that layer. Zero does not purge every
cached byte. A positive age is the maximum time a prior result may serve.
Eligibility, eviction, invalidation or failure can end reuse sooner.

| PostgreSQL setting | Default in seconds | Purpose and reason for the default |
|---|---:|---|
| `lakehouse.data_validation_max_age` | **0** | Recheck access to a cached Parquet file on open. An immutable file can still be deleted or become unreadable to the current credentials. A positive value can delay noticing that change. |
| `lakehouse.validation_max_age` | **300** | Amortize eligible checks of previously read metadata. Five minutes limits the ordinary window for those checks. The manifest list still requires a check. |
| `lakehouse.table_max_age` | **300** | Reuse an eligible table lookup for up to five minutes. A commit by another engine may go unseen for that long. Use zero when each statement needs a fresh catalog answer. |
| `lakehouse.catalog_config_max_age` | **600** | REST route and storage defaults usually change less often than table snapshots. Keep the existing ten-minute bound. Responses containing storage credentials stay out of the cross-statement cache. |

These defaults preserve the previous freshness policy. They are not
universal performance optima. Setting all four to 600 would also change
the access and external-writer visibility windows. The data age is a
privileged setting. The other three are session settings. The effective
maximum for these reuse decisions is 600 seconds. The metadata setting
can accept a larger number for the separate validation study.

## Opt in to ten minutes for analytics

Use the [analytics profile](../../../../scripts/perf/analytics_data_age.sql)
on a dedicated connection **only if up to ten minutes of delayed detection
of storage revocation or deletion is acceptable**. Load the extension first.
A superuser or a role granted SET on this parameter can apply the profile.
The file changes one session setting. It leaves table visibility, metadata
checks, memory and worker settings alone. To compare the policies manually
use separate connections and run the same queries in each.

```sql
-- Control on one connection
SET lakehouse.data_validation_max_age = 0;

-- Analytics on the other connection
SET lakehouse.data_validation_max_age = 600;
```

Use an isolated cache owner per arm for independent first passes. Repeat
on the same connection to measure reuse. Check the actual values below.
Close both connections after the experiment or use
`RESET lakehouse.data_validation_max_age` to restore the configured default.
Avoid returning a modified session to a connection pool.

A warm read may still issue GETs for uncached ranges, manifest lists
and ineligible files. The validation study also sends every check.
This profile sets a bounded age for eligible files. It does not simulate
a catalog that was resolved outside the query or disable validation
indefinitely. On older PostgreSQL builds that always check data files,
setting an age cannot avoid those requests.

## Check the values that apply to your connection

After the extension is loaded, run the [four-age query](../../../../scripts/perf/reader_ages.sql)
in the workload session. It shows seconds, scope, source and the legacy
configuration switch in one result. On an older installation the catalog
row previews the conversion. A missing setting is shown as unavailable.
PostgreSQL may display an equivalent duration such as `10min` in SHOW.
The query reads the setting and unit from `pg_settings`.

```sql
BEGIN;
SET LOCAL lakehouse.catalog_config_max_age = 60;
SET LOCAL lakehouse.table_max_age = 0;
-- Run a representative read here.
ROLLBACK;
```

The example permits reuse of REST configuration for 60 seconds and asks
for the table on each statement. The switch `lakehouse.cache_catalog_config`
defaults on. Off still forces zero, even with a positive age. Leave it on
and use one duration for ordinary configuration. The table answer also
depends on the validity of its configuration.

A positive data age only applies to eligible reads with the instance cache.
Check the statement form, snapshot, identity and write epoch. A cache hit
does not restart the clock. A positive value can serve cached data after
an external revocation. Test with the deployment's actual access policy.
For version differences see the [settings reference](../../../../specs/lakehouse/modules/02i-settings-reference.md).

## Upgrade from catalog_config_ttl

Replace the old name with `lakehouse.catalog_config_max_age`. A bare value
under the old name was milliseconds. Use the nearest whole second, rounding
half up. The largest possible increase is half a second. If that increase
would exceed a freshness requirement, explicitly round down or choose zero.

| Old value | New setting in seconds |
|---|---:|
| 0 or 499 ms | 0 |
| 500 ms | 1 |
| 1,500 ms | 2 |
| 15,000 ms | 15 |
| 600,000 ms | 600 |

At shared preload the server imports an old startup value once as a
fallback and logs a warning. An explicit new value wins. An invalid
old value or one present at late module load gives a zero fallback.
The import does not rewrite files. Replace old entries in server files,
including ALTER SYSTEM overrides, and in startup arguments before the
next reload. Restart to retire the imported default. Update role,
database, client and session settings separately before upgrading.
After load, the fork refuses the removed setting. Stock PostgreSQL may
accept an inert placeholder. Check the four-age query after reconnecting.

Older builds understand the old name. For rollback keep the original
values and units. Neither the rounding nor the name change applies to
Parquet checks, metadata checks, or table answers.

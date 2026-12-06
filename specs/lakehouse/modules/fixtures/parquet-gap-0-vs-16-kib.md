# Banked 2 MiB Parquet prefetch with zero and 16 KiB gaps

Both arms used the same fork module from `e3004cdf57f9152e9223e04a5e12e241e98ae9ab`,
SHA-256 `55a7b1bce43716307ce4d6be54455ddd5281564ff0153fb26a062008bd2d379d`.
The PostgreSQL 20devel test installation used extension 1.30, with live
Lakekeeper v2 and Garage on dataserver3. The benchmark used `budgeted`
window growth and coalescing on, and set only
`lakehouse.parquet_range_gap_bytes` to 0 or 16384 across arms. The effective
whole-group threshold was 10000 in every execution, which disables
whole-group fetches. Both arms used `work_mem=4MB`, cache and transport
pool off, JIT off and one in-flight object request.

The wide scan computes six sums over pinned `store_sales`. The first-row
control selects the same six columns with `LIMIT 1`. Timings include
execution and fetching the SQL result. Object response bytes count HTTP
bodies for signed object requests. Catalog HTTP calls are outside this
count. Extra gap bytes count distinct Parquet offsets fetched beyond the
zero-gap byte union. The signed recorder verified identical ordered object
requests and exact per-object Parquet coverage across the two arms in
every comparison. Every Parquet data GET returned `206`. The whole GETs
served Iceberg manifests and manifest lists.

## SF1 paired medians

Table snapshot `7550140865775105066` contains 2,880,404 rows in 8 files.

| Query | Gap | Range GET | Whole GET | HEAD | Total object requests | Response bytes | Coalesced GET body bytes | Extra gap bytes vs zero | Seconds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `wide` | 0 | 153 | 3 | 8 | 164 | 20,539,905 | 6,168,324 | 0 | 14.404 (14.136–14.958) |
| `wide` | 16 KiB | 153 | 3 | 8 | 164 | 20,539,905 | 6,168,324 | 0 | 13.601 (13.233–13.877) |
| `limit6` | 0 | 20 | 3 | 1 | 24 | 955,837 | 0 | 0 | 0.409 (0.386–0.426) |
| `limit6` | 16 KiB | 20 | 3 | 1 | 24 | 955,837 | 0 | 0 | 0.398 (0.382–0.398) |

`wide` result digest `9ae5c7dedccd51715b416bca9f45b8bba2c23383958f3eba5aaf57d6a989af85`.
Signed object trace SHA-256 `255621e92eae5294138df8d8c6e5b0253d84bd28201bbd578c1aa749b66954a3`.

`limit6` result digest `e99be5644c8c9c0524b4e84ec968c04049980539d0ded08ed0b987fbae0d7231`.
Signed object trace SHA-256 `e61d34ea2bc168202444dd69903c08dfe41e9901c3ed198ac6fa1d8bdaedee8e`.

Three alternating pairs. Parentheses give the observed minimum and
maximum. Paired wall times in execution order are below.

| Query | Pair | Run order | Zero gap (s) | 16 KiB (s) |
|---|---:|---|---:|---:|
| `wide` | 1 | Zero first | 14.136 | 13.601 |
| `wide` | 2 | 16 KiB first | 14.958 | 13.233 |
| `wide` | 3 | Zero first | 14.404 | 13.877 |
| `limit6` | 1 | Zero first | 0.409 | 0.398 |
| `limit6` | 2 | 16 KiB first | 0.386 | 0.382 |
| `limit6` | 3 | Zero first | 0.426 | 0.398 |

## SF10 one run per arm

Table snapshot `4463670873295696396` contains 28,800,991 rows in 73 files.

| Query | Gap | Range GET | Whole GET | HEAD | Total object requests | Response bytes | Coalesced GET body bytes | Extra gap bytes vs zero | Seconds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `wide` | 0 | 1,326 | 2 | 73 | 1,401 | 231,800,705 | 97,031,917 | 0 | 141.085 |
| `wide` | 16 KiB | 1,326 | 2 | 73 | 1,401 | 231,800,705 | 97,031,917 | 0 | 140.336 |
| `limit6` | 0 | 20 | 2 | 1 | 23 | 1,346,224 | 0 | 0 | 0.474 |
| `limit6` | 16 KiB | 20 | 2 | 1 | 23 | 1,346,224 | 0 | 0 | 0.418 |

`wide` result digest `9ec5dd13e709a7018972a17045e9363e1b7c50a24a1a547c8403e7ba04139151`.
Signed object trace SHA-256 `92f21dd0ea52af97b346ef4991f18f94306fc91ce3550e3f110171e273baeb79`.

`limit6` result digest `e4756f849bfdd4c86da3eeb888678c341fbf1c8e09c41e5d5e1c61d59e9c1f57`.
Signed object trace SHA-256 `95944d9eb14f2a9acccdbb4922b80810558d26b50fc72ec825074d4668143b5a`.

One execution per arm, zero gap first. These timings are single observations.

## Interpretation and revision scope

Zero and 16 KiB had the same measured request count and transferred
the same bytes on these pinned scans. This qualifies parity at the
measured single-group layouts. The
[controlled multi-group receipt](parquet-gap-default.json) separately
demonstrates that the 16 KiB policy can bridge a gap when eligible.

The gap branch was rebased onto `3a96b89fa90fc2f27ea5a05d0484aeb804f51743`
with PostgreSQL extension SQL 1.31. The benchmark above used the
banked extension 1.30 module to isolate the setting. The rebased source
passed 334 Rust tests, 17 Python performance tests, shared-source
checks and a stock PostgreSQL 19 default and rollback smoke. Earlier
[paired prefetch medians](parquet-prefetch-default.json) measured
the 1 MiB to 2 MiB cap change at zero gap and cover a separate comparison.

## SQL

```sql
SELECT
    CAST(SUM(CAST(ss_sold_date_sk AS DECIMAL(18,2))) AS DECIMAL(30,2)) AS ss_sold_date_sk,
    CAST(SUM(CAST(ss_item_sk AS DECIMAL(18,2))) AS DECIMAL(30,2)) AS ss_item_sk,
    CAST(SUM(CAST(ss_customer_sk AS DECIMAL(18,2))) AS DECIMAL(30,2)) AS ss_customer_sk,
    CAST(SUM(CAST(ss_store_sk AS DECIMAL(18,2))) AS DECIMAL(30,2)) AS ss_store_sk,
    CAST(SUM(CAST(ss_ticket_number AS DECIMAL(18,2))) AS DECIMAL(30,2)) AS ss_ticket_number,
    CAST(SUM(CAST(ss_net_profit AS DECIMAL(18,2))) AS DECIMAL(30,2)) AS ss_net_profit
FROM store_sales;

SELECT ss_sold_date_sk, ss_item_sk, ss_customer_sk, ss_store_sk, ss_ticket_number, ss_net_profit
FROM store_sales
LIMIT 1;
```

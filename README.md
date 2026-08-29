# Test Assignment — Data Engineer / Data Analyst

## Contents

```
├── README.md                        ← this file
├── docs/part1_solutions.md          ← Part 1: the four real data problems
├── docs/part4_answers.md            ← Part 4: analytical answers
├── sql/funnel_agg.sql               ← Part 3: the aggregation query (documented)
├── dags/fb_ads_insights_dag.py      ← Part 2: Airflow DAG
├── scripts/{load_docker,build_agg,analysis}.sh  ← runnable pipeline
└── results/marketing_funnel_agg_result.csv      ← query output (5,173 rows)
```

> **Data:** the 5 source CSVs are not committed (112 MB; one file exceeds GitHub's
> 100 MB limit). Place them into `data/` before running — see "How to run" step 0.

Layout: `data/` holds the source CSVs (not in git); `scripts/` is the runnable
pipeline; `results/` holds the produced aggregation.

## How to run

**ClickHouse (Docker) + data + aggregation + analysis**

```bash
# 1. Start ClickHouse (CSVs live in ./data; mounted at /data inside the container)
docker run -d --name tz-nvs-clickhouse \
  -p 8123:8123 -p 9000:9000 \
  -e CLICKHOUSE_DB=tz_nvs \
  -v "$(pwd)/data:/data" \
  clickhouse/clickhouse-server:latest

# 2. Load the 5 CSVs into tz_nvs.* tables
scripts/load_docker.sh

# 3. Build the final funnel table (5,178 rows)
scripts/build_agg.sh

# 4. Reproduce Part 4 numbers
scripts/analysis.sh
```

Query directly: `docker exec -it tz-nvs-clickhouse clickhouse-client`.

**Airflow DAG (Part 2)**

```bash
pip install apache-airflow apache-airflow-providers-clickhouse requests pendulum
export AIRFLOW_HOME=~/airflow && airflow db init && airflow scheduler & airflow webserver
cp dags/fb_ads_insights_dag.py $AIRFLOW_HOME/dags/
airflow connections add fb_marketing --conn-type http \
  --conn-login '<app_id>' --conn-password '<app_secret>' \
  --conn-extra '{"access_token":"<token>","ad_account_ids":["act_<id>"]}'
airflow connections add fb_ads_clickhouse --conn-type clickhouse \
  --conn-host '<host>' --conn-port 9000 --conn-login default --conn-password '<pw>'
airflow variables set fb_ads_etl_config '{"lookback_days":3,"breakdowns":["age","country","gender"]}'
airflow dags unpause fb_ads_insights
```

## Assumptions

- **Subject identity**: `user_id` when valid, else `device_id`. 72% of funnel rows have `user_id='undefined'`, so the fallback carries most of the funnel. A single person spanning devices counts twice — inherent to the data.
- **Funnel users** are unique subjects per (date, adset, ad, step), not a strict sequence: a user who sees paywall without email_submit still counts in paywall. Sequence-enforced counts would be lower.
- **Spend shares by age** computed within the (date, adset, ad) grain, since spend_data is split across 7 age rows per grain; rows with zero total spend get share 0, not NULL, to keep arithmetic well-defined.
- **Plans**: only `1Week`/`4Week`/`12Week` count toward the three plan shares; `1Month-Apple`, `3Month-Apple` (3 rows) excluded.
- **LTV** summed (never averaged) per the brief; `source_ltv` likewise.
- **Unsub within 12h**: `app_events.timestamp >= subscribed_users.timestamp AND ≤ 43,200s`. Negative offsets (unsub before subscribe) excluded as clock/join artifacts.
- **Key spine + LEFT JOINs** (not FULL OUTER): ClickHouse fills unmatched full-outer columns with type defaults (`''`, `1970-01-01`) rather than NULLs, which corrupted the output key — the query instead materializes the union of keys from all sources and LEFT JOINs facts onto it. Funnel grains with no spend (organic/direct) and spend with no funnel events are both kept rather than dropped.
- **FB DAG**: no real credentials — placeholders via Connections/Variables; window = last 3 complete UTC days; snapshots keyed `(snapshot_date, stat_date)`.

## Data issues found

| Issue | Evidence | Handling |
|---|---|---|
| `user_id` mostly missing | 521,272 / 720,067 = 72% `undefined` | `coalesce`-style fallback to `device_id` |
| Rare unmapped plans | `1Month-Apple` (2), `3Month-Apple` (1) | excluded from plan shares, noted |
| Junk gender values | `"I'd rather skip this one"` (94), empty (14) | excluded from both gender shares ( Female% + Male% < 1 by design) |
| Age shares don't sum to 1 | avg sum 0.919 | `Unknown` age (358 rows) deliberately outside the four buckets |
| LTV join coverage | 7,151 subs → 7,137 with LTV (14 misses) | `ifNull(ltv, 0)` so totals stay complete |
| Adset/ad naming drift | same ad_id under differing name strings | `any()` per grain; production should use a slowly-changing dimension |
| Funnel sequence violations | users in later steps without earlier ones | counted anyway (documented) — strict ordering would need window functions |
| Spend without funnel and vice versa | 2,823 zero-spend grains, 2,512 unnamed grains | retained via FULL OUTER JOIN |
| Events after end of spend window | funnel to 06-13 18:59, spend to 06-13 | truncated by data, not query |
| 15 funnel rows with empty adset/ad ids | aggregated into a bogus `(1970-01-01,'','')` grain | filtered out in the spine |
| Spend grains with no funnel match | 2,818 zero-funnel grains (test campaigns etc.) | retained, spend preserved |
| `FULL OUTER JOIN` default-value trap | unmatched columns become `''`/epoch, not NULL | keys-spine pattern used instead |

## What could be improved in production

- **Identity**: a real `device_id ↔ user_id` mapping table; per-user dedup across devices before counting.
- **Sequence-true funnel**: window functions (`anyIf` + ordered scans) to require step order, not just step presence.
- **Materialized aggregation**: rebuild daily via Airflow into a partitioned `AggregatingMergeTree` (state columns like `uniqExactState`) instead of a one-shot CTAS, so dashboards are incremental and cheap.
- **Dimensions**: `dim_adset`/`dim_ad` SCD-2 tables instead of `any(ad_name)`; creative metadata (static/video, concept) for creative-level analysis.
- **DAG hardening**: FB async batch API for large account sets, incremental state table instead of `ALTER TABLE DELETE` windows, Snowplow-style event contract tests before publish.
- **Quality gates as data**: persist validation results (`dq_results`) with run_id and deploy SHA so regressions are queryable, and wire the checks into CI + on-call routing (Part 1, Problem 4).
- **Attribution**: last-touch joins understate multi-touch ads; a proper attribution model (or at least first/last comparison) before budget decisions.

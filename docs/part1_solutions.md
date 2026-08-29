# Part 1 — Real Data Problems: Solutions

**Scope:** experiment identity, experiment schema, wide-table metadata strategy, post-release data quality.
**Stack assumed:** event ingestion (web/mobile → collector → Kafka → ClickHouse), Airflow, dbt-lite SQL transforms, Grafana/Prometheus for monitoring, Slack/PagerDuty for alerting.

---

## Problem 1 — Frontend and backend data are not synced

### Root cause
Experiment assignment happens in the browser/app (client-side bucketing), so the variant travels only on frontend events. The backend that emits `subscribe` has no knowledge of the assignment, so the variant has to be *reconstructed* afterwards by joining backend events to earlier frontend events by `device_id`/`user_id` — a temporal `ASOF`-style join over huge event tables, executed repeatedly by every analyst.

The invariant we want: **assignment is decided once, stored server-side, and attached to every downstream event of that user for the lifetime of the experiment.**

### 1.1 Making frontend and backend use the same experiment identifiers

Move from *client-side bucketing* to **server-side assignment with client-side caching**:

1. **Assignment service (or "bucketing" endpoint).** First session event triggers `GET /experiments/assign?user_id&device_id&experiment_keys=...`. The service:
   - resolves the stable subject id (`user_id`, falling back to `device_id` until login, then links the two via an identity graph),
   - hashes `subject_id + experiment_key + salt` → deterministic bucket. Determinism means the same user always gets the same variant even if they clear frontend state — no drift between frontend and backend,
   - persists the assignment to an **assignment log** (itself just an event: `experiment_assigned { experiment_key, version, variant, subject_id, ts }`),
   - returns the full active assignment set in one call.
2. **Shared context object.** Both frontend and backend consume the same contract. On the frontend the assignment set lives in a context injected into *every* tracker call; on the backend it is fetched once per request/session and put into the request context, so when the payment service emits `subscribe`, it stamps the same `experiment_key`/`variant` pair the frontend used. One JSON schema, versioned, owned by the data team — this is the contract that makes the two sides identical rather than merely similar.
3. **Identity unification.** `device_id` ↔ `user_id` mapping maintained by the identity service; the backend enriches events with the resolved id so late login doesn't split one person into two subjects (this is the classic source of "assignment found for a different id than the event").
4. **Migration path (pragmatic):** server-side assignment cannot land overnight. Interim step: the collector (or a Kafka streams job) **enriches backend events at ingest** with the latest assignment for that subject, using the assignment log — an `ASOF` join done *once, centrally, streaming*, instead of every analyst doing it batch. This removes the per-analyst heavy join immediately while the full server-side rollout proceeds.

### 1.2 Avoiding losing test parameters during releases

- **Experiment config as versioned code/registry** (DB table or git-tracked YAML, deployed through CI — not hand-edited in the tracking plan):
  `experiment_key | version | variants | traffic % | start/end | owner | schema (required params)`.
- **Contract tests in CI.** Every release that touches frontend, backend, or the tracking plan runs a check: for each *active* experiment, all required events must carry `experiment_key` and `variant`. A release that drops the param fails CI before it can reach prod.
- **Sticky-version rule.** Bumping an experiment `version` creates a *new* assignment generation; the old version keeps resolving for users already bucketed until the experiment ends. Releases never mutate a live experiment's meaning in place.
- **Event schema registry with compatibility checks** (the same discipline as Kafka schema registry): adding params is fine; removing/renaming a param used by a live experiment breaks the contract and blocks the release.

### 1.3 Reducing heavy joins in ClickHouse

1. **Enrich at ingest, not at query time.** As above: the assignment lands on the event row when it's written. The `subscribe` row already contains the variant → analysis is a plain `GROUP BY variant`.
2. **Materialized columns / default-expression columns.** `experiments Map(LowCardinality(String), LowCardinality(String))` on the event table, with hot keys (`experiment_key`, `variant`) materialized as `MATERIALIZED experiments['exp_paypal_v3']`. Queries filter on the extracted column; no join at all.
3. **Pre-aggregated assignment table** (`Assignments` ReplacingMergeTree keyed by `(subject_id, experiment_key, version)`) — small, always up to date, and the *only* place the ASOF pattern is used (in the streaming enricher, once).
4. **Dictionary lookups instead of joins** for small dims (experiment metadata, campaign names): `dictGet('experiment_dict', 'variant_name', key)`. Dictionaries live in memory and are the ClickHouse-native replacement for star-schema joins.
5. **Projections / materialized views** for the standard funnels (users per variant per step per day) so the common dashboard query never scans raw events.

### 1.4 Data quality checks & monitoring

| Check | Mechanism | Alert |
|---|---|---|
| Assignment coverage: % of backend `subscribe` events having a variant | hourly Airflow sensor → SQL check | < 98% page |
| Variant distribution stationary (no 90/10 skew on a 50/50 test) | chi-square / share check per experiment | 3σ → Slack, 5σ → page |
| Experiment params present on *all* event types in the tracking plan | schema-diff job comparing observed vs expected columns | Slack with diff |
| Assignment log freshness | timestamp lag vs now | page |
| `device_id`↔`user_id` link anomalies (one id mapped to many) | identity-graph cardinality check | Slack |
| Slow drift: new experiment keys appearing in events but not in the registry | new-key detector (Problem 3 pipeline) | Slack |

Anything that blocks a decision (coverage) pages; anything that merely informs (new key) posts to Slack. Alert routing is decided by *can an analyst produce a wrong number because of this*, not by severity words.

---

## Problem 2 — Every new A/B test creates a new parameter

### What's wrong with the current model
`paypal_test`, `applepay_test`, `paypal_declines_test` as columns is **schema-per-experiment**: unbounded column growth, DDL on every launch, sparse data, and no clean answer to "which tests was this user in?" when tests overlap.

### Proposed structure: an `experiments` dimension + a map on events

**a) Experiment registry (dimension table):**

```sql
CREATE TABLE dim_experiments (
    experiment_key  LowCardinality(String),   -- 'paypal_declines'
    version         UInt16,                   -- 1, 2, ... restarts bump this
    variant         LowCardinality(String),   -- 'control','treatment_a',...
    description     String,
    owner           LowCardinality(String),
    started_at      DateTime DEFAULT 0,
    ended_at        DateTime DEFAULT 0,
    traffic_pct     UInt8
) ENGINE = ReplacingMergeTree ORDER BY (experiment_key, version, variant);
```

**b) Assignment fact (one row per subject per experiment per version):**

```sql
CREATE TABLE fact_experiment_assignments (
    subject_id      String,          -- resolved user_id, else device_id
    experiment_key  LowCardinality(String),
    version         UInt16,
    variant         LowCardinality(String),
    assigned_at     DateTime
) ENGINE = ReplacingMergeTree ORDER BY (subject_id, experiment_key, version);
```

**c) On the wide event table**, instead of one column per test:

```sql
experiments Map(LowCardinality(String), LowCardinality(String))
-- e.g. {'paypal_declines':'treatment_a', 'new_selling_page':'control'}
```
plus materialized helper columns for the one or two tests currently driving dashboards.

### How test name / version / group are stored
- **Test name** → `experiment_key` (registry-enumerated, snake_case, never free text from the client; unknown keys are quarantined, see Problem 3).
- **Version** → integer bumped whenever traffic, variants, or targeting change in a way that must not be mixed with previous exposure. `experiment_key + version` is the immutable identity of a test generation; analysis always filters on both.
- **Group** → `variant` value inside the map / assignment row, taken from the registry's allowed set. No ad-hoc spellings (`test` vs `Test` vs `1`) can enter.

### Handling multiple parallel tests on the same user
- The map naturally supports overlap: one row, N concurrent assignments, no fan-out.
- **Layering / mutual exclusion:** registry declares each experiment's *layer* (e.g. `pricing`, `checkout_ui`, `onboarding`). A user gets at most one experiment per layer → no interference inside a layer; different layers compose. Enforced by the assignment service, not by analyst discipline.
- **Interaction analysis stays cheap:** `experiments['pricing_test']` × `experiments['ui_test']` crosstab is a plain two-key `GROUP BY`, no self-join.
- Assignment uniqueness (`subject_id, experiment_key, version`) via ReplacingMergeTree + `argMax` read pattern guarantees no double-assignment rows after merges.

---

## Problem 3 — Wide ClickHouse tables and new parameters

### Strategy: three tiers + a discovery pipeline

**Tier 1 — columns** (hot, structured, filtered/aggregated often): `event_name`, `experiment_key`, `variant`, `subscription_plan`, `adset_id`, `spend`, …
**Tier 2 — the JSON/map residue** (`raw_meta String` / `meta Map`): every field not promoted, kept on the row so nothing is ever *lost*, queryable via `JSONExtract`/map access when needed.
**Tier 3 — archival/audit**: the untouched original payload in object storage (S3), so any parsing bug is recoverable.

### Detecting new metadata parameters
A scheduled **schema-drift job** (Airflow, hourly):
1. Sample the last N hours of events (or a dedicated tail topic).
2. Extract key sets: `JSONExtractKeys(raw_meta)` / `mapKeys(meta)` → `arrayJoin`.
3. Diff against `dim_event_schema` (table of known `(event_name, param, type, first_seen, last_seen, owner)`).
4. Output: new params, params that vanished, type changes.

### Deciding which parameters become columns
Promotion criteria (any two):
- appears in ≥ X% of rows of its event type (density — ClickHouse hates sparse columns; they still cost a file per part);
- used in a WHERE/GROUP BY of a production dashboard or a scheduled query;
- a numeric that gets aggregated (sums of `spend`, `ltv`);
- required by a live experiment's contract;
- cardinality is LowCardinality-friendly.

Demotion is the other half: a column whose density drops below threshold for 30 days gets removed back to Tier 2 (metadata-only), with a deprecation note. The column set is a *managed* artifact, reviewed weekly, not an append-only ratchet.

### Keeping non-important parameters available
They never leave the row: `raw_meta` stays on the event, so `JSONExtractFloat(raw_meta, 'paypal_fee')` works for one-off analysis without a backfill. For very low-frequency-but-analyzed fields, a nightly materialized view extracts them into a narrow side table (`event_params(event_ts, event_id, key, value)`) so the sparse data has a home that isn't the wide table.

### Alerting on appearance/disappearance
- **Appears (new param):** Slack to `#data-alerts` with event name, key, sample value, first seen. If the key matches a naming pattern of experiments (`*_test`, `exp_*`) → also opens a ticket: someone launched a test without registering it.
- **Disappears / goes null:** this is the release-regression signal (Problem 4). Alert when a param that had ≥ X% density for 7 consecutive days drops below X/2 in one hour — sudden nulls after a deploy mean the field stopped being sent.
- **Blocking vs informing:** if the param is in the registry as *required*, the pipeline that consumes it halts and pages; otherwise it's informational.

---

## Problem 4 — Missing data after releases

Regressions here look like: an event type stops arriving, a param goes null, volume halves. All are *distribution shifts*, and the detection must be time-correlated with deploys.

### Monitoring design

**1. Baseline expectations table.** For each `(event_name, param)`: expected hourly volume range (from rolling 28-day seasonality, day-of-week aware), expected non-null rate, expected cardinality. This is what "normal" means, computed, not guessed.

**2. Post-release canary checks (the core of it).** Deploy events (from CI webhooks) feed a `deploys` table. For T+1h and T+24h after each release:
   - per-event-name volume vs baseline band (z-score on log volume),
   - non-null rate per required param,
   - distinct `device_id` count per event (catches partial SDK loss — volume same but fewer unique users),
   - funnel step ratios (e.g. `paywall/subscribe`) — a broken purchase path shows up as ratio break even when totals look fine,
   - schema diff (Problem 3 job) — new/missing params.
   Fail → **auto-rollback recommendation + page**, with the deploy SHA in the alert.

**3. Continuous (not only post-release) checks**, because breaks also come from SDK config, CDN, collector outages:
   - ingestion freshness (max event ts per source lag),
   - volume anomaly detection (STL/holiday-aware or simple robust z-score) per event,
   - null-rate trend per param,
   - cross-source consistency: `spend_data` vs internal revenue ledger; `subscribed_users` count vs payment provider export (reconciles independently measured truths).

**4. Where it runs.** Airflow DAG `dq_checks` every 15 min for freshness/volume, hourly for schema drift and funnel ratios, triggered canary bound to deploy events. Results land in a `dq_results` table → Grafana dashboard ("data health") and alert rules. Every check row stores: check, entity, observed, expected, z-score, deploy_sha proximity — so the on-call can answer "did release X break this?" with one query.

**5. Ownership & process.** Each check has an owner (data eng for pipeline, FE/BE team for their params). A release that fails its canary is not "done". Quarterly game-day: intentionally drop a param in staging, verify the alert fires within one cycle — monitoring that has never fired is indistinguishable from broken monitoring.

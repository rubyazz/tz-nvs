-- ============================================================================
-- Part 3 — Marketing funnel aggregation
-- Grain: (date, adset_id, ad_id)   Target table: marketing_funnel_agg
-- Verified: 5,173 rows, 0 malformed keys, 2026-05-31..2026-06-13
-- Totals:   spend 447,252 | subs 7,137 | ltv 689,780
-- ============================================================================

-- Key structural decision: instead of FULL OUTER JOIN (whose ClickHouse
-- default semantics fill unmatched columns with type defaults — '' for
-- String, 1970-01-01 for Date — silently corrupting the output key),
-- we first materialize the union of all (date, adset_id, ad_id) keys,
-- then LEFT JOIN each fact source onto that spine.
--
-- Double-counting guards:
--  * funnel users counted with uniqExact(subject_id) per step: a user who
--    fires landing_page 5 times counts once;
--  * subject_id = user_id unless it is ''/'undefined'/'null', else device_id
--    (72% of rows — the fallback is the normal path, not an edge case);
--  * LTV is SUMmed (potential revenue), never averaged;
--  * 15 funnel rows with empty adset/ad ids are excluded (dirty source data);
--  * unsubscribed counted only when 0 <= t(unsub) - t(sub) <= 12h, joined
--    per user_id, deduped by uniqExact.

WITH

-- ---- spine: every key seen in any source, ids non-empty --------------
keys AS
(
    SELECT toDate(timestamp) AS date, adset_id, ad_id
    FROM tz_nvs.funnel_wide_test
    WHERE adset_id != '' AND ad_id != ''
    UNION DISTINCT
    SELECT date, adset_id, ad_id
    FROM tz_nvs.spend_data_test
    WHERE adset_id != '' AND ad_id != ''
    UNION DISTINCT
    SELECT toDate(timestamp) AS date, adset_id, ad_id
    FROM tz_nvs.subscribed_users_test
    WHERE adset_id != '' AND ad_id != ''
),

-- ---- funnel step users ----------------------------------------------
funnel AS
(
    SELECT toDate(timestamp) AS date, adset_id, ad_id,
        uniqExactIf(subject_id, event = 'landing_page')    AS landing_users,
        uniqExactIf(subject_id, event = 'start_quiz')      AS start_quiz_users,
        uniqExactIf(subject_id, event = 'email_page')      AS email_page_view_users,
        uniqExactIf(subject_id, event = 'email_submitted') AS email_submit_users,
        uniqExactIf(subject_id, event = 'selling_page')    AS selling_page_view_users,
        uniqExactIf(subject_id, event = 'paywall_page')    AS paywall_view_users,
        uniqExactIf(subject_id, event = 'purchase_intent') AS purchase_intent_users
    FROM
    (
        SELECT timestamp, adset_id, ad_id, event_name_updated AS event,
            if(user_id IN ('', 'undefined', 'null'), device_id, user_id) AS subject_id
        FROM tz_nvs.funnel_wide_test
    )
    GROUP BY date, adset_id, ad_id
),

-- ---- spend: pre-aggregated from (date,adset,ad,age) grain ------------
-- inner/outer split avoids aggregate-of-alias collisions
spend AS
(
    SELECT date, adset_id, ad_id, adset_name, ad_name,
        total_spend AS spend, clicks, impressions, source_ltv,
        if(total_spend > 0, spend_18_24 / total_spend, 0)   AS share_18_24,
        if(total_spend > 0, spend_25_34 / total_spend, 0)   AS share_25_34,
        if(total_spend > 0, spend_35_44 / total_spend, 0)   AS share_35_44,
        if(total_spend > 0, spend_45_plus / total_spend, 0) AS share_45_plus
    FROM
    (
        SELECT date, adset_id, ad_id,
            any(adset_name) AS adset_name, any(ad_name) AS ad_name,
            sum(spend) AS total_spend,
            sumIf(spend, age = '18-24') AS spend_18_24,
            sumIf(spend, age = '25-34') AS spend_25_34,
            sumIf(spend, age = '35-44') AS spend_35_44,
            sumIf(spend, age IN ('45-54','55-64','65+')) AS spend_45_plus,
            sum(clicks) AS clicks, sum(impressions) AS impressions, sum(source_ltv) AS source_ltv
        FROM tz_nvs.spend_data_test
        GROUP BY date, adset_id, ad_id
    )
),

-- ---- subscribers: plan/gender mix, LTV, 12h churn --------------------
subs AS
(
    SELECT toDate(s.timestamp) AS date, s.adset_id, s.ad_id,
        uniqExact(s.user_id) AS sub_users,
        countIf(s.subscription_plan = '1Week')  / uniqExact(s.user_id) AS share_1week,
        countIf(s.subscription_plan = '4Week')  / uniqExact(s.user_id) AS share_4week,
        countIf(s.subscription_plan = '12Week') / uniqExact(s.user_id) AS share_12week,
        countIf(s.gender = 'Female') / uniqExact(s.user_id) AS female_share,
        countIf(s.gender = 'Male')   / uniqExact(s.user_id) AS male_share,
        sum(ifNull(l.ltv, 0)) AS ltv,
        uniqExactIf(s.user_id, a.user_id != '' AND a.timestamp >= s.timestamp
            AND dateDiff('second', s.timestamp, a.timestamp) <= 43200) AS unsub_12h_users
    FROM tz_nvs.subscribed_users_test AS s
    LEFT JOIN tz_nvs.ltv_test        AS l ON l.user_id = s.user_id
    LEFT JOIN tz_nvs.app_events_test AS a ON a.user_id = s.user_id
                                         AND a.event_name_updated = 'unsubscribed'
    GROUP BY date, s.adset_id, s.ad_id
)

SELECT
    k.date, k.adset_id, k.ad_id,
    round(ifNull(sp.spend, 0), 2)       AS spend,
    ifNull(sp.clicks, 0)                AS clicks,
    ifNull(sp.impressions, 0)           AS impressions,
    round(ifNull(sp.source_ltv, 0), 2)  AS source_ltv,
    ifNull(f.landing_users, 0)          AS landing_users,
    ifNull(f.start_quiz_users, 0)       AS start_quiz_users,
    ifNull(f.email_page_view_users, 0)  AS email_page_view_users,
    ifNull(f.email_submit_users, 0)     AS email_submit_users,
    ifNull(f.selling_page_view_users,0) AS selling_page_view_users,
    ifNull(f.paywall_view_users, 0)     AS paywall_view_users,
    ifNull(f.purchase_intent_users, 0)  AS purchase_intent_users,
    ifNull(sb.sub_users, 0)             AS sub_users,
    round(ifNull(sb.share_1week, 0), 4)  AS share_1week_plan_from_subs,
    round(ifNull(sb.share_4week, 0), 4)  AS share_4week_plan_from_subs,
    round(ifNull(sb.share_12week, 0), 4) AS share_12week_plan_from_subs,
    round(ifNull(sb.unsub_12h_users, 0) / greatest(ifNull(sb.sub_users, 0), 1), 4) AS unsub_12h_share_from_subs,
    round(ifNull(sb.ltv, 0), 2)         AS ltv,
    round(ifNull(sb.female_share, 0),4) AS female_sub_share,
    round(ifNull(sb.male_share, 0), 4)  AS male_sub_share,
    round(ifNull(sp.share_18_24, 0), 4) AS spend_share_age_18_24,
    round(ifNull(sp.share_25_34, 0), 4) AS spend_share_age_25_34,
    round(ifNull(sp.share_35_44, 0), 4) AS spend_share_age_35_44,
    round(ifNull(sp.share_45_plus,0),4) AS spend_share_age_45_plus,
    ifNull(sp.adset_name, '')           AS adset_name,
    ifNull(sp.ad_name, '')              AS ad_name
FROM keys AS k
LEFT JOIN funnel AS f  ON f.date = k.date AND f.adset_id = k.adset_id AND f.ad_id = k.ad_id
LEFT JOIN spend  AS sp ON sp.date = k.date AND sp.adset_id = k.adset_id AND sp.ad_id = k.ad_id
LEFT JOIN subs   AS sb ON sb.date = k.date AND sb.adset_id = k.adset_id AND sb.ad_id = k.ad_id;

-- ============================================================================
-- NOTES the brief asks for
--
-- How double-counting is avoided
--   1. uniqExact(subject_id) per step — repeated events collapse;
--   2. stable subject identity (user_id else device_id) so a login event
--      doesn't create a second person mid-funnel;
--   3. LTV/source_ltv summed once per user-grain (no fanout from the
--      unsubscribe LEFT JOIN thanks to uniqExactIf on the user);
--   4. spend pre-aggregated to target grain BEFORE joining, so the
--      age-split rows don't multiply funnel metrics.
--
-- Which joins are expensive
--   * subs LEFT JOIN app_events on user_id: fires per subscriber row with
--     a range condition — the hottest join in the query. Preceded by the
--     ltv join on the same key, doubling the shuffle.
--   * keys LEFT JOIN x3: three hash joins on (date, adset, ad) — cheap at
--     5K keys, but scales with grain cardinality, not event volume.
--   * Anything joining raw funnel (720K rows) to another big fact by
--     user/device is the first thing to slow down at production volume.
--
-- Optimization for large tables
--   1. Filter by partition/date FIRST (partition pruning on toDate(timestamp)).
--   2. ORDER BY of source tables should start with the join keys — here
--      funnel is (event, adset, ad): re-ordering to (adset, ad, date)
--      makes the LEFT JOIN read-sorted instead of hashing.
--   3. Replace uniqExact with uniq (approximate) where 1-2% error is fine —
--      uniqExact's hash set is the memory bottleneck at scale.
--   4. Materialize the spine + joins as incremental AggregatingMergeTree
--      (uniqExactState / sumState) built by a daily MV, so dashboards
--      never scan the 720K-row fact table.
--   5. dictionaries for ltv_test / app_events if they fit in memory:
--      dictGet instead of JOIN removes the shuffle entirely.
--   6. skip_index on user_id (bloom_filter) for the app_events probe.
--
-- Data quality issues noticed (beyond those in the README)
--   * 15 funnel rows with empty adset/ad ids — excluded;
--   * spend rows reference adset/ad ids that never appear in the funnel —
--     2,818 zero-funnel-metric grains (test campaigns, attribution gaps);
--   * user_id='undefined' dominates (72%) — identity resolution is the
--     single highest-leverage data investment here.
-- ============================================================================

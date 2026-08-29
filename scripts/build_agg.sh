#!/bin/zsh
set -e
cd "/Users/yersabd/Desktop/job projects/tz-nvs"
D() { docker exec -i tz-nvs-clickhouse clickhouse-client "$@"; }

D --query "DROP TABLE IF EXISTS tz_nvs.marketing_funnel_agg"

D --multiquery << 'SQL'
CREATE TABLE tz_nvs.marketing_funnel_agg
(
    date Date, adset_id String, ad_id String,
    spend Float64, clicks UInt64, impressions UInt64, source_ltv Float64,
    landing_users UInt64, start_quiz_users UInt64,
    email_page_view_users UInt64, email_submit_users UInt64,
    selling_page_view_users UInt64, paywall_view_users UInt64, purchase_intent_users UInt64,
    sub_users UInt64,
    share_1week_plan_from_subs Float64, share_4week_plan_from_subs Float64, share_12week_plan_from_subs Float64,
    unsub_12h_share_from_subs Float64,
    ltv Float64,
    female_sub_share Float64, male_sub_share Float64,
    spend_share_age_18_24 Float64, spend_share_age_25_34 Float64,
    spend_share_age_35_44 Float64, spend_share_age_45_plus Float64,
    adset_name String, ad_name String
) ENGINE = MergeTree ORDER BY (date, adset_id, ad_id);

INSERT INTO tz_nvs.marketing_funnel_agg
WITH
-- canonical key universe: any (date, adset, ad) seen in any source, ids non-empty
keys AS
(
    SELECT toDate(timestamp) AS date, adset_id, ad_id
    FROM tz_nvs.funnel_wide_test WHERE adset_id != '' AND ad_id != ''
    UNION DISTINCT
    SELECT date, adset_id, ad_id FROM tz_nvs.spend_data_test
    WHERE adset_id != '' AND ad_id != ''
    UNION DISTINCT
    SELECT toDate(timestamp) AS date, adset_id, ad_id FROM tz_nvs.subscribed_users_test
    WHERE adset_id != '' AND ad_id != ''
),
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
spend AS
(
    SELECT
        date, adset_id, ad_id,
        adset_name, ad_name,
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
SQL

echo "=== FINAL VERIFY ==="
D --query "SELECT count() rows, min(date), max(date), countIf(adset_id='' OR date='1970-01-01') bad, round(sum(spend),0) spend, sum(sub_users) subs, round(sum(ltv),0) ltv FROM tz_nvs.marketing_funnel_agg FORMAT PrettyCompactNoEscapes"
echo "=== SHARE SANITY ==="
D --query "SELECT round(avg(spend_share_age_18_24+spend_share_age_25_34+spend_share_age_35_44+spend_share_age_45_plus),3) age_sum, round(avg(share_1week_plan_from_subs+share_4week_plan_from_subs+share_12week_plan_from_subs),3) plan_sum FROM tz_nvs.marketing_funnel_agg WHERE sub_users>0"
echo "=== COVERAGE ==="
D --query "SELECT countIf(spend=0) zero_spend, countIf(adset_name='') no_names, countIf(sub_users>0) with_subs, count() total FROM tz_nvs.marketing_funnel_agg FORMAT PrettyCompactNoEscapes"

# export the final table for review
mkdir -p results
D --query "SELECT * FROM tz_nvs.marketing_funnel_agg ORDER BY date, adset_id, ad_id FORMAT CSVWithNames" > results/marketing_funnel_agg_result.csv
echo "exported: results/marketing_funnel_agg_result.csv ($(wc -l < results/marketing_funnel_agg_result.csv) lines)"

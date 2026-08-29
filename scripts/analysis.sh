#!/bin/zsh
set -e
cd "/Users/yersabd/Desktop/job projects/tz-nvs"
D() { docker exec -i tz-nvs-clickhouse clickhouse-client "$@"; }

echo "########## TASK 1: FUNNEL DROP-OFF ##########"
D --query "
WITH steps AS
(
    SELECT
        countDistinctIf(subject_id, event = 'landing_page')    AS landing,
        countDistinctIf(subject_id, event = 'start_quiz')      AS quiz,
        countDistinctIf(subject_id, event = 'email_page')      AS email_page,
        countDistinctIf(subject_id, event = 'email_submitted') AS email_sub,
        countDistinctIf(subject_id, event = 'selling_page')    AS selling,
        countDistinctIf(subject_id, event = 'paywall_page')    AS paywall,
        countDistinctIf(subject_id, event = 'purchase_intent') AS intent,
        countDistinctIf(subject_id, event = 'subscribe')       AS subscribe
    FROM (SELECT event_name_updated AS event,
          if(user_id IN ('','undefined','null'), device_id, user_id) AS subject_id
          FROM tz_nvs.funnel_wide_test)
)
SELECT
    landing, quiz, email_page, email_sub, selling, paywall, intent, subscribe,
    round(quiz/landing*100,1)        AS step2_pct,
    round(email_page/quiz*100,1)     AS step3_pct,
    round(email_sub/email_page*100,1) AS step4_pct,
    round(selling/email_sub*100,1)   AS step5_pct,
    round(paywall/selling*100,1)     AS step6_pct,
    round(intent/paywall*100,1)      AS step7_pct,
    round(subscribe/intent*100,1)    AS step8_pct
FROM steps FORMAT Vertical"

echo "########## TASK 2: TOP 5 BY LTV-SPEND ##########"
D --query "
SELECT
    adset_id, ad_id, adset_name, ad_name,
    round(sum(ltv) - sum(spend), 2) AS net_ltv,
    round(sum(spend), 2) AS total_spend,
    round(sum(ltv), 2)   AS total_ltv,
    sum(landing_users)   AS landing,
    sum(sub_users)       AS subs,
    round((sum(ltv)-sum(spend)) / sum(spend), 2) AS roi
FROM tz_nvs.marketing_funnel_agg
GROUP BY adset_id, ad_id, adset_name, ad_name
HAVING sum(landing_users) >= 100 AND sum(spend) > 0
ORDER BY net_ltv DESC
LIMIT 5 FORMAT PrettyCompactNoEscapes"

echo "########## TASK 3: PLAN QUALITY ##########"
D --query "
SELECT
    s.subscription_plan AS plan,
    uniqExact(s.user_id) AS subscribers,
    round(sum(ifNull(l.ltv,0)), 0) AS total_ltv,
    round(sum(ifNull(l.ltv,0)) / uniqExact(s.user_id), 2) AS avg_ltv,
    round(uniqExactIf(s.user_id, a.timestamp >= s.timestamp
        AND dateDiff('second', s.timestamp, a.timestamp) <= 43200)
        / uniqExact(s.user_id) * 100, 2) AS unsub_12h_pct
FROM tz_nvs.subscribed_users_test s
LEFT JOIN tz_nvs.ltv_test l ON l.user_id = s.user_id
LEFT JOIN (SELECT user_id, min(timestamp) AS timestamp FROM tz_nvs.app_events_test
           WHERE event_name_updated='unsubscribed' GROUP BY user_id) a
    ON a.user_id = s.user_id
WHERE s.subscription_plan IN ('1Week','4Week','12Week')
GROUP BY plan ORDER BY subscribers DESC FORMAT PrettyCompactNoEscapes"

echo "########## EXTRA: PLAN x DAY-OF-COHORT STABILITY ##########"
D --query "
SELECT subscription_plan, toDate(timestamp) AS day, count() AS subs
FROM tz_nvs.subscribed_users_test
WHERE subscription_plan IN ('1Week','4Week','12Week')
GROUP BY plan, day ORDER BY day, plan LIMIT 15 FORMAT PrettyCompactNoEscapes"

#!/bin/zsh
set -e
cd "/Users/yersabd/Desktop/job projects/tz-nvs"
D() { docker exec -i tz-nvs-clickhouse clickhouse-client "$@"; }

D --query "CREATE DATABASE IF NOT EXISTS tz_nvs"

D --multiquery << 'SQL'
CREATE TABLE tz_nvs.funnel_wide_test
(
    device_id String, user_id String, timestamp DateTime64(3),
    adset_id String, ad_id String, event_name_updated LowCardinality(String)
) ENGINE = MergeTree ORDER BY (event_name_updated, adset_id, ad_id);

CREATE TABLE tz_nvs.subscribed_users_test
(
    device_id String, user_id String, timestamp DateTime64(3),
    adset_id String, ad_id String, event_name_updated LowCardinality(String),
    subscription_plan LowCardinality(String), gender LowCardinality(String), age LowCardinality(String)
) ENGINE = MergeTree ORDER BY (adset_id, ad_id);

CREATE TABLE tz_nvs.ltv_test (user_id String, ltv Float64) ENGINE = MergeTree ORDER BY user_id;

CREATE TABLE tz_nvs.spend_data_test
(
    date Date, adset_id String, ad_id String, adset_name String, ad_name String,
    spend Float64, impressions UInt64, clicks UInt64, source_ltv Float64, age LowCardinality(String)
) ENGINE = MergeTree ORDER BY (date, adset_id, ad_id);

CREATE TABLE tz_nvs.app_events_test
(
    user_id String, timestamp DateTime64(3), event_name_updated LowCardinality(String)
) ENGINE = MergeTree ORDER BY (user_id);
SQL

D --query "INSERT INTO tz_nvs.funnel_wide_test FORMAT CSVWithNames" < data/funnel_wide_test.csv
D --query "INSERT INTO tz_nvs.subscribed_users_test FORMAT CSVWithNames" < data/subscribed_users_test.csv
D --query "INSERT INTO tz_nvs.ltv_test FORMAT CSVWithNames" < data/ltv_test.csv
D --query "INSERT INTO tz_nvs.spend_data_test FORMAT CSVWithNames" < data/spend_data_test.csv
D --query "INSERT INTO tz_nvs.app_events_test FORMAT CSVWithNames" < data/app_events_test.csv

echo "=== LOADED ==="
D --query "SELECT name, total_rows FROM system.tables WHERE database='tz_nvs' ORDER BY name FORMAT PrettyCompactNoEscapes"

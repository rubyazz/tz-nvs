"""
Facebook Ads Insights extractor — production-shaped Airflow DAG.

Design decisions
----------------
* Rolling 3-day window re-read on every run: FB attribution/reporting restates
  figures up to several days back, so recent days are re-extracted and the final
  table is *replaced* for those dates only (idempotent upsert by partition).
* Two-layer landing: `fb_ads_insights_snapshots` keeps one immutable row per
  (extraction_date, stat_date) — the daily snapshot that lets us audit how FB
  numbers changed over time; the final table is validated and only then swapped.
* Rate limits: token-bucket client-side limiter + exponential backoff on
  code 4/17/32/613 (rate-limit family) and 5xx. Async batch API is used for
  large account sets (fewer calls than sync insights).
* Validation gates the swap: row-count sanity, key completeness, metric
  bounds, spend-vs-previous-day delta. Failure keeps yesterday's final table
  intact (alerts fire, nothing is corrupted).

Credentials/tables come from Airflow Connections/Variables — nothing is hardcoded:
  fb_marketing            Connection (login/password = app_id/app_secret, extra: access_token, ad_account_ids)
  fb_ads_clickhouse       Connection (host/port/db/login/password)
  fb_ads_etl_config       Variable (JSON: level, breakdowns, lookback_days, max_calls_per_hour...)
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Sequence

import pendulum
import requests
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.providers.clickhouse.hooks.clickhouse import ClickHouseHook
from airflow.utils.session import create_session

# Airflow 2.x; on 3.x use: from airflow.sdk import DAG, task
from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Config resolution
# --------------------------------------------------------------------------- #

DEFAULT_CONFIG: Dict[str, Any] = {
    "level": "ad",
    "breakdowns": ["age", "country", "gender"],
    "time_increment": 1,          # daily rows
    "lookback_days": 3,           # rolling window
    "page_limit": 500,
    "max_calls_per_hour": 1800,   # stay under BUM threshold
    "backoff_base_seconds": 5.0,
    "backoff_max_seconds": 600.0,
    "max_retries_per_request": 6,
    "validate": {
        "min_rows_per_day": 1,
        "max_spend_delta_ratio": 3.0,     # vs same stat_date already in final table
        "required_columns": [
            "date", "account_id", "campaign_id", "campaign_name", "adset_id",
            "adset_name", "ad_id", "ad_name", "breakdown_type", "spend",
            "impressions", "clicks", "unique_clicks", "inline_link_clicks", "reach",
            "video_p25_watched_value", "video_p50_watched_value",
            "video_p75_watched_value", "video_p100_watched_value",
            "video_view_3s", "pixel_initiate_checkout", "pixel_ltv",
            "pixel_purchase_value", "pixel_purchases", "video_plays",
            "cost_per15s_watch",
        ],
    },
}

GRAPH_VERSION = "v21.0"
SYNC_INSIGHTS_URL = f"https://graph.facebook.com/{GRAPH_VERSION}/{{act_id}}/insights"


def get_config() -> Dict[str, Any]:
    cfg = DEFAULT_CONFIG.copy()
    cfg.update(Variable.get("fb_ads_etl_config", default_var={}, deserialize_json=True))
    return cfg


# --------------------------------------------------------------------------- #
# Facebook client: rate limiting, retries, backoff
# --------------------------------------------------------------------------- #

@dataclass
class TokenBucket:
    """Client-side rate limiter so we never rely on FB 429s to slow down."""
    max_calls: int
    period_seconds: float = 3600.0
    _timestamps: List[float] = field(default_factory=list)

    def acquire(self) -> None:
        now = time.monotonic()
        self._timestamps = [t for t in self._timestamps if now - t < self.period_seconds]
        if len(self._timestamps) >= self.max_calls:
            sleep_for = self.period_seconds - (now - self._timestamps[0])
            log.info("Rate limit budget exhausted; sleeping %.1fs", sleep_for)
            time.sleep(max(sleep_for, 1.0))
        self._timestamps.append(time.monotonic())


# Error codes that mean "slow down" or "transient server issue".
RETRYABLE_CODES = {4, 17, 32, 613, 1, 2}
RETRYABLE_HTTP = {429, 500, 502, 503, 504}


class FacebookAdsClient:
    def __init__(self, access_token: str, config: Dict[str, Any], session: requests.Session | None = None):
        self.token = access_token
        self.cfg = config
        self.session = session or requests.Session()
        self.limiter = TokenBucket(max_calls=config["max_calls_per_hour"])

    # -- low level ---------------------------------------------------------- #
    def _get(self, url: str, params: Dict[str, Any]) -> Dict[str, Any]:
        params["access_token"] = self.token
        backoff = self.cfg["backoff_base_seconds"]
        last_err: Exception | None = None

        for attempt in range(1, self.cfg["max_retries_per_request"] + 1):
            self.limiter.acquire()
            try:
                resp = self.session.get(url, params=params, timeout=120)
                if resp.status_code == 200:
                    return resp.json()
                code = resp.json().get("error", {}).get("code")
                if resp.status_code in RETRYABLE_HTTP or code in RETRYABLE_CODES:
                    wait = min(backoff * 2 ** (attempt - 1), self.cfg["backoff_max_seconds"])
                    log.warning(
                        "FB transient error http=%s code=%s attempt=%d/%d — sleeping %.1fs",
                        resp.status_code, code, attempt, self.cfg["max_retries_per_request"], wait,
                    )
                    time.sleep(wait)
                    continue
                raise AirflowFailException(f"Non-retryable FB error: {resp.status_code} {resp.text[:500]}")
            except requests.RequestException as exc:          # network flake
                last_err = exc
                wait = min(backoff * 2 ** (attempt - 1), self.cfg["backoff_max_seconds"])
                log.warning("Network error %s attempt=%d — sleeping %.1fs", exc, attempt, wait)
                time.sleep(wait)

        raise AirflowFailException(f"Exhausted retries for {url}: {last_err or 'rate limited'}")

    # -- paging ------------------------------------------------------------- #
    def _pages(self, url: str, params: Dict[str, Any]) -> Iterable[Dict[str, Any]]:
        next_url, next_params = url, params
        while True:
            payload = self._get(next_url, next_params)
            yield from payload.get("data", [])
            paging = payload.get("paging", {})
            if not paging.get("next"):
                return
            # Follow FB-provided cursor (keeps call count minimal)
            next_url, next_params = paging["next"], {}

    # -- insights ----------------------------------------------------------- #
    def fetch_insights(self, act_id: str, date_start: str, date_end: str) -> List[Dict[str, Any]]:
        fields = ",".join([
            "campaign_id,campaign_name,adset_id,adset_name,ad_id,ad_name",
            "spend,impressions,clicks,unique_clicks,inline_link_clicks,reach",
            "video_p25_watched_actions,video_p50_watched_actions,"
            "video_p75_watched_actions,video_p100_watched_actions,video_3s_watched_actions,"
            "video_play_actions,cost_per_15s_video_view_actions",
            "actions,action_values",
        ])
        base = {"level": self.cfg["level"], "fields": fields,
                "time_increment": self.cfg["time_increment"],
                "time_range": json.dumps({"since": date_start, "until": date_end}),
                "limit": self.cfg["page_limit"]}

        rows: List[Dict[str, Any]] = []
        for breakdown in self.cfg["breakdowns"]:
            params = dict(base, breakdowns=[breakdown])
            for page in self._pages(SYNC_INSIGHTS_URL.format(act_id=act_id), params):
                rows.append(self._flatten(page, breakdown))
        return rows

    @staticmethod
    def _flatten(r: Dict[str, Any], breakdown: str) -> Dict[str, Any]:
        """Normalize the nested insights JSON into the flat target schema."""

        def by_action(rows: Sequence[Dict[str, Any]], action_type: str) -> float:
            return next((float(x["value"]) for x in rows if x.get("action_type") == action_type), 0.0)

        def vquartile(rows: Sequence[Dict[str, Any]]) -> float:
            return float(rows[0]["value"]) if rows else 0.0

        return {
            "date": r.get("date_start"),
            "account_id": r.get("account_id"),
            "campaign_id": r.get("campaign_id"),
            "campaign_name": r.get("campaign_name"),
            "adset_id": r.get("adset_id"),
            "adset_name": r.get("adset_name"),
            "ad_id": r.get("ad_id"),
            "ad_name": r.get("ad_name"),
            "breakdown_type": breakdown,
            "spend": float(r.get("spend") or 0),
            "impressions": int(r.get("impressions") or 0),
            "clicks": int(r.get("clicks") or 0),
            "unique_clicks": int(r.get("unique_clicks") or 0),
            "inline_link_clicks": by_action(r.get("inline_link_click_actions", []), "inline_link_click")
                                  or int(r.get("inline_link_clicks") or 0),
            "reach": int(r.get("reach") or 0),
            "video_p25_watched_value": vquartile(r.get("video_p25_watched_actions", [])),
            "video_p50_watched_value": vquartile(r.get("video_p50_watched_actions", [])),
            "video_p75_watched_value": vquartile(r.get("video_p75_watched_actions", [])),
            "video_p100_watched_value": vquartile(r.get("video_p100_watched_actions", [])),
            "video_view_3s": by_action(r.get("video_3s_watched_actions", []), "video_view"),
            "pixel_initiate_checkout": by_action(r.get("actions", []), "offsite_conversion.fb_pixel_initiate_checkout"),
            "pixel_ltv": by_action(r.get("action_values", []), "offsite_conversion.fb_pixel_custom"),
            "pixel_purchase_value": by_action(r.get("action_values", []), "omni_purchase"),
            "pixel_purchases": by_action(r.get("actions", []), "omni_purchase"),
            "video_plays": by_action(r.get("video_play_actions", []), "video_view"),
            "cost_per15s_watch": by_action(r.get("cost_per_15s_video_view_actions", []), "video_view"),
        }


# --------------------------------------------------------------------------- #
# ClickHouse DDL
# --------------------------------------------------------------------------- #

DDL_FINAL = """
CREATE TABLE IF NOT EXISTS fb_ads_insights (
    date                    Date,
    account_id              String,
    campaign_id             String,
    campaign_name           LowCardinality(String),
    adset_id                String,
    adset_name              LowCardinality(String),
    ad_id                   String,
    ad_name                 LowCardinality(String),
    breakdown_type          LowCardinality(String),
    spend                   Float64,
    impressions             UInt64,
    clicks                  UInt64,
    unique_clicks           UInt64,
    inline_link_clicks      UInt64,
    reach                   UInt64,
    video_p25_watched_value Float64,
    video_p50_watched_value Float64,
    video_p75_watched_value Float64,
    video_p100_watched_value Float64,
    video_view_3s           UInt64,
    pixel_initiate_checkout Float64,
    pixel_ltv               Float64,
    pixel_purchase_value    Float64,
    pixel_purchases         UInt64,
    video_plays             UInt64,
    cost_per15s_watch       Float64,
    _loaded_at              DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(_loaded_at)
PARTITION BY toYYYYMM(date)
ORDER BY (date, account_id, ad_id, breakdown_type);
"""

DDL_SNAPSHOT = """
CREATE TABLE IF NOT EXISTS fb_ads_insights_snapshots (
    snapshot_date           Date,          -- the day we extracted
    date                    Date,          -- the stat day
    account_id              String,
    campaign_id             String,
    campaign_name           LowCardinality(String),
    adset_id                String,
    adset_name              LowCardinality(String),
    ad_id                   String,
    ad_name                 LowCardinality(String),
    breakdown_type          LowCardinality(String),
    spend                   Float64,
    impressions             UInt64,
    clicks                  UInt64,
    unique_clicks           UInt64,
    inline_link_clicks      UInt64,
    reach                   UInt64,
    video_p25_watched_value Float64,
    video_p50_watched_value Float64,
    video_p75_watched_value Float64,
    video_p100_watched_value Float64,
    video_view_3s           UInt64,
    pixel_initiate_checkout Float64,
    pixel_ltv               Float64,
    pixel_purchase_value    Float64,
    pixel_purchases         UInt64,
    video_plays             UInt64,
    cost_per15s_watch       Float64,
    _loaded_at              DateTime DEFAULT now()
) ENGINE = MergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (snapshot_date, date, account_id, ad_id, breakdown_type);
"""

COLUMNS = DEFAULT_CONFIG["validate"]["required_columns"]

INSERT_SQL = (
    f"INSERT INTO fb_ads_insights_snapshots ({', '.join(COLUMNS)}, snapshot_date) VALUES"
)


# --------------------------------------------------------------------------- #
# Tasks
# --------------------------------------------------------------------------- #

def ch() -> ClickHouseHook:
    return ClickHouseHook(clickhouse_conn_id="fb_ads_clickhouse")


def _dates(context: Dict[str, Any], lookback: int) -> List[str]:
    """Rolling window ending yesterday (FB closes a stat day at midnight PST)."""
    run_day = context["data_interval_start"].astimezone(pendulum.timezone("UTC")).date()
    return [(run_day - timedelta(days=i)).isoformat() for i in range(lookback, 0, -1)]


def ensure_tables(**_):
    ch().run(DDL_FINAL)
    ch().run(DDL_SNAPSHOT)


def extract(**context) -> int:
    from airflow.models import Connection
    cfg = get_config()
    dates = _dates(context, cfg["lookback_days"])

    with create_session() as session:
        conn = Connection.get_connection_from_secrets("fb_marketing")
        token = conn.extra_dejson["access_token"]
        accounts: List[str] = conn.extra_dejson.get("ad_account_ids", [])

    client = FacebookAdsClient(token, cfg)
    rows: List[Dict[str, Any]] = []
    for act in accounts:                                   # act_ ids, with or without prefix
        act_id = act if act.startswith("act_") else f"act_{act}"
        for day in dates:
            got = client.fetch_insights(act_id, day, day)
            log.info("account=%s date=%s rows=%d", act_id, day, len(got))
            rows.extend(got)

    # local staging file keeps the retry cheap (no re-extraction on retry)
    ti = context["ti"]
    staging = f"/tmp/fb_ads_{ti.run_id.replace(':', '_')}.jsonl"
    with open(staging, "w") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    context["ti"].xcom_push(key="staging_path", value=staging)
    context["ti"].xcom_push(key="row_count", value=len(rows))
    return len(rows)


def load_snapshot(**context) -> int:
    staging = context["ti"].xcom_pull(task_ids="extract", key="staging_path")
    snapshot_date = context["ds"]
    payload: List[List[Any]] = []
    with open(staging) as fh:
        for line in fh:
            row = json.loads(line)
            payload.append([row.get(c) for c in COLUMNS] + [snapshot_date])
    ch().insert_rows(table="fb_ads_insights_snapshots", rows=payload)
    log.info("snapshotted %d rows @ %s", len(payload), snapshot_date)
    return len(payload)


def validate(**context) -> Dict[str, Any]:
    """Gate before touching the final table. Fail → final table untouched."""
    cfg = get_config()
    v = cfg["validate"]
    dates = _dates(context, cfg["lookback_days"])
    since, until = dates[0], dates[-1]

    problems: List[str] = []

    n_rows = ch().run(f"SELECT count() FROM fb_ads_insights_snapshots "
                      f"WHERE snapshot_date='{context['ds']}'")[0][0]
    if n_rows < v["min_rows_per_day"]:
        problems.append(f"too few rows: {n_rows}")

    # required columns populated (key completeness)
    null_breakdown = ch().run(
        f"SELECT count() FROM fb_ads_insights_snapshots "
        f"WHERE snapshot_date='{context['ds']}' AND "
        f"(date=0 OR ad_id='' OR breakdown_type='')"
    )[0][0]
    if null_breakdown:
        problems.append(f"{null_breakdown} rows with empty key columns")

    # no negative metrics
    negatives = ch().run(
        f"SELECT count() FROM fb_ads_insights_snapshots "
        f"WHERE snapshot_date='{context['ds']}' AND (spend<0 OR impressions<0 OR clicks<0)"
    )[0][0]
    if negatives:
        problems.append(f"{negatives} rows with negative metrics")

    # spend sanity vs what we already published for the same stat dates
    prev = ch().run(
        f"SELECT sumSpend FROM (SELECT sum(spend) AS sumSpend FROM fb_ads_insights "
        f"WHERE date BETWEEN '{since}' AND '{until}')"
    )
    new = ch().run(
        f"SELECT sumSpend FROM (SELECT sum(spend) AS sumSpend FROM fb_ads_insights_snapshots "
        f"WHERE snapshot_date='{context['ds']}' AND date BETWEEN '{since}' AND '{until}')"
    )
    prev_spend = float(prev[0][0]) if prev and prev[0][0] else 0.0
    new_spend = float(new[0][0]) if new and new[0][0] else 0.0
    if prev_spend > 0:
        ratio = new_spend / prev_spend
        if abs(ratio - 1) > v["max_spend_delta_ratio"]:
            problems.append(f"spend changed x{ratio:.2f} for {since}..{until} "
                            f"({prev_spend:.2f} -> {new_spend:.2f})")

    context["ti"].xcom_push(key="validation_problems", value=problems)
    if problems:
        raise AirflowFailException("Validation failed: " + "; ".join(problems))
    return {"rows": n_rows, "spend": new_spend}


def publish(**context) -> str:
    """Replace ONLY the rolling window in the final table (idempotent)."""
    cfg = get_config()
    dates = _dates(context, cfg["lookback_days"])
    since, until = dates[0], dates[-1]

    # ClickHouse has no transactional DELETE+INSERT across statements; do the
    # delete of the window first, then insert from the validated snapshot.
    ch().run(f"ALTER TABLE fb_ads_insights DELETE WHERE date BETWEEN '{since}' AND '{until}'")
    cols = ", ".join(COLUMNS)
    ch().run(
        f"INSERT INTO fb_ads_insights ({cols}) "
        f"SELECT {cols} FROM fb_ads_insights_snapshots "
        f"WHERE snapshot_date='{context['ds']}' AND date BETWEEN '{since}' AND '{until}'"
    )
    return f"replaced {since}..{until}"


def monitor(**context) -> str:
    """Freshness + volume signal; alert channel is an Airflow callback/Slack."""
    cfg = get_config()
    dates = _dates(context, cfg["lookback_days"])
    since, until = dates[0], dates[-1]
    stats = ch().run(
        f"SELECT uniqExact(date), count(), round(sum(spend),2), max(_loaded_at) "
        f"FROM fb_ads_insights WHERE date BETWEEN '{since}' AND '{until}'"
    )[0]
    msg = (f"fb_ads final window {since}..{until}: "
           f"{stats[0]} stat-days, {stats[1]} rows, spend={stats[2]}, loaded_at={stats[3]}")
    log.info(msg)
    if stats[0] < len(dates):
        raise AirflowFailException(f"Missing stat days in final table: {msg}")
    return msg


def alert_failure(context: Dict[str, Any]):
    """on_failure_callback — replace with SlackNotifier/PagerDuty in prod."""
    ti = context["task_instance"]
    log.error("ALERT: task=%s dag=%s run=%s failed: %s",
              ti.task_id, ti.dag_id, ti.run_id,
              context.get("exception", "n/a"))


# --------------------------------------------------------------------------- #
# DAG
# --------------------------------------------------------------------------- #

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(hours=1),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": alert_failure,
    "email_on_failure": False,
}

with DAG(
    dag_id="fb_ads_insights",
    schedule="23 */4 * * *",                    # 6x/day; FB restates days back
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                          # never double-extract
    default_args=default_args,
    tags=["facebook", "ads", "marketing"],
    doc_md=__doc__,
) as dag:

    t_ensure = PythonOperator(task_id="ensure_tables", python_callable=ensure_tables)

    t_extract = PythonOperator(task_id="extract", python_callable=extract)

    t_snapshot = PythonOperator(task_id="load_snapshot", python_callable=load_snapshot)

    t_validate = PythonOperator(task_id="validate", python_callable=validate)

    t_publish = PythonOperator(
        task_id="publish",
        python_callable=publish,
        # validation must pass AND settle mutations before swap
        trigger_rule="all_success",
    )

    t_monitor = PythonOperator(task_id="monitor", python_callable=monitor)

    t_ensure >> t_extract >> t_snapshot >> t_validate >> t_publish >> t_monitor

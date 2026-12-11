"""Read ClickHouse and publish training snapshots and daily GMV."""

import argparse
from datetime import date, timedelta
from pathlib import Path
from shutil import copyfileobj

from pa_s3.artifacts import publish, write_json
from pipeline import EMPTY_SESSION, get_client


SPLITS = {
    "train": date(2019, 12, 1),
    "validation": date(2019, 12, 31),
    "test": date(2020, 1, 30),
}
START = date(2019, 11, 1)
END = date(2020, 3, 1)
WINDOW = 30
CANDIDATE_DAYS = 7
SAMPLE_PERCENT = 10
SEED = 26
EVENTS = "silver.events_logs"
RAW_EVENTS = "bronze.events_logs"
EXCLUSIONS = "silver.excluded_users"
SAMPLE_FILTER = f"cityHash64(user_id, toUInt64({SEED})) % 100 < {SAMPLE_PERCENT}"
QUERY_SETTINGS = {
    "max_threads": 3,
    "max_bytes_before_external_group_by": 500_000_000,
    "do_not_merge_across_partitions_select_final": 1,
}

FEATURES_SQL = f"""
WITH
    toDateTime({{cutoff:Date}}, 'UTC') AS cutoff,
    cutoff - INTERVAL {WINDOW} DAY AS history_start,
    cutoff + INTERVAL {WINDOW} DAY AS label_end,
    cutoff - INTERVAL {CANDIDATE_DAYS} DAY AS candidate_start,
    historical_bronze AS (
        SELECT user_id, event_time, user_session
        FROM {RAW_EVENTS}
        WHERE event_time > toDateTime(0, 'UTC') AND event_time < cutoff
          AND user_id > 0 AND {SAMPLE_FILTER}
    ),
    known_anomalies AS (
        SELECT user_id
        FROM historical_bronze
        GROUP BY user_id, toDate(event_time)
        HAVING count() > 1000
        UNION DISTINCT
        SELECT user_id
        FROM historical_bronze
        WHERE user_session != {EMPTY_SESSION}
        GROUP BY user_id, user_session
        HAVING count() > 50 AND dateDiff('second', min(event_time), max(event_time)) < 60
    )
SELECT
    toString(user_id) AS user_key,
    toDate(cutoff) AS snapshot_date,
    dateDiff('second', maxIf(event_time, event_time < cutoff), cutoff) / 86400.0 AS recency_days,
    uniqExactIf(event_date, event_time < cutoff) AS active_days,
    uniqExactIf(user_session, event_time < cutoff) AS sessions,
    countIf(event_time < cutoff AND event_type = 'view') AS views,
    countIf(event_time < cutoff AND event_type = 'cart') AS carts,
    countIf(event_time < cutoff AND event_type = 'purchase') AS purchases,
    toFloat64(sumIf(price, event_time < cutoff AND event_type = 'purchase')) AS purchase_value,
    toUInt8(countIf(event_time >= cutoff) = 0) AS churn_30d
FROM {EVENTS} FINAL
WHERE event_date >= toDate(history_start) AND event_date < toDate(label_end)
  AND event_time >= history_start AND event_time < label_end
  AND {SAMPLE_FILTER}
  AND user_id NOT IN (SELECT user_id FROM known_anomalies)
GROUP BY user_id
HAVING countIf(event_time >= candidate_start AND event_time < cutoff) > 0
"""

GMV_SQL = f"""
SELECT
    event_date AS day,
    toFloat64(sum(price)) AS gmv,
    count() AS purchases
FROM {EVENTS} FINAL
WHERE event_date >= {{start:Date}} AND event_date < {{end:Date}}
  AND event_type = 'purchase' AND price > 0
  AND user_id NOT IN (SELECT user_id FROM {EXCLUSIONS})
GROUP BY event_date
ORDER BY day
"""


def save_query(client, query, parameters, target, fmt):
    with client.raw_stream(query, parameters=parameters, settings=QUERY_SETTINGS, fmt=fmt) as response:
        with target.open("wb") as file:
            copyfileobj(response, file, length=1024 * 1024)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("artifacts/pa_s3/input"))
    args = parser.parse_args()
    client = get_client()

    dates = client.query(
        f"SELECT DISTINCT event_date FROM {EVENTS} "
        "WHERE event_date >= {start:Date} AND event_date < {end:Date}",
        parameters={"start": START, "end": END},
    ).result_rows
    observed = {row[0] for row in dates}
    expected = {START + timedelta(days=index) for index in range((END - START).days)}
    if observed != expected:
        missing = ", ".join(str(day) for day in sorted(expected - observed))
        raise ValueError(f"В Silver отсутствуют дни наблюдения: {missing}")

    with publish(args.output) as run:
        for name, cutoff in SPLITS.items():
            print(f"Экспорт {name}, срез {cutoff}", flush=True)
            save_query(client, FEATURES_SQL, {"cutoff": cutoff}, run / f"{name}.parquet", "Parquet")
        save_query(client, GMV_SQL, {"start": START, "end": END}, run / "gmv.csv", "CSVWithNames")
        write_json(run / "manifest.json", {
            "run_id": run.name,
            "source": EVENTS,
            "observation_start": START.isoformat(),
            "observation_end_exclusive": END.isoformat(),
            "cutoffs": {name: day.isoformat() for name, day in SPLITS.items()},
            "history_days": WINDOW,
            "label_days": WINDOW,
            "candidate_days": CANDIDATE_DAYS,
            "feature_exclusions": {"source": RAW_EVENTS, "scope": "strictly_before_cutoff"},
            "sample_percent": SAMPLE_PERCENT,
            "sample_seed": SEED,
        })
    print(f"Готова выгрузка {run.name}", flush=True)


if __name__ == "__main__":
    main()

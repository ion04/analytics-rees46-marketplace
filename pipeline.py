"""
ClickHouse: Medallion Architecture Pipeline (Bronze -> Silver -> Gold).

Команды:
    python pipeline.py tables      # Создание БД и таблиц
    python pipeline.py load        # CSV → Bronze; materialized views → Silver и DLQ
    python pipeline.py silver      # Справочник товаров и список аномальных пользователей
    python pipeline.py channels    # Построение витрины каналов (Gold)
    python pipeline.py spend       # Генерация синтетических расходов (Gold)
    python pipeline.py cohorts     # Построение витрины когорт (Gold)
    python pipeline.py views       # Создание аналитических представлений в gold
    python pipeline.py             # Запуск всего пайплайна
"""
import glob
import os
import sys

import clickhouse_connect
import numpy as np
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

DATA_GLOB = os.getenv("DATA_CSV", "data/*.csv")
SEED = int(os.getenv("SEED", "26"))

_client = None


def get_client():
    """Подключение создаётся при первом обращении."""
    global _client
    if _client is None:
        _client = clickhouse_connect.get_client(
            host=os.getenv("CLICKHOUSE_HOST", "localhost"),
            port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
            username=os.getenv("CLICKHOUSE_USER", "default"),
            password=os.getenv("CLICKHOUSE_PASSWORD", ""),
            send_receive_timeout=3600,
        )
    return _client


# 1. Схема слоёв Bronze, Silver и Gold

BRONZE_DDL = [
    "CREATE DATABASE IF NOT EXISTS bronze",
    """
    CREATE TABLE IF NOT EXISTS bronze.events_logs (
        event_time     DateTime('UTC') COMMENT 'Время события',
        user_id        UInt64 COMMENT 'Идентификатор пользователя',
        product_id     UInt64 COMMENT 'Идентификатор товара',
        category_id    UInt64 COMMENT 'Идентификатор категории',
        event_type     LowCardinality(String) COMMENT 'Тип события',
        category_code  LowCardinality(String) COMMENT 'Код категории товара',
        brand          LowCardinality(String) COMMENT 'Бренд товара',
        price          Decimal64(2) COMMENT 'Цена товара',
        user_session   UUID COMMENT 'Идентификатор сессии',
        _ingestion_time DateTime('UTC') DEFAULT now() COMMENT 'Время загрузки',
        _source_system LowCardinality(String) COMMENT 'Имя исходного файла'
    )
    ENGINE = MergeTree()
    PARTITION BY toYYYYMM(event_time)
    ORDER BY (event_type, user_id)
    COMMENT 'Бронзовый слой'
    """,
]

SILVER_DDL = [
    "CREATE DATABASE IF NOT EXISTS silver",
    "CREATE DATABASE IF NOT EXISTS dlq",
    "CREATE DATABASE IF NOT EXISTS etl",
    """
    CREATE TABLE IF NOT EXISTS silver.events_logs (
        event_date     Date,
        event_time     DateTime('UTC'),
        user_id        UInt64,
        product_id     UInt64,
        category_id    UInt64,
        event_type     LowCardinality(String),
        category_code  LowCardinality(String),
        brand          LowCardinality(String),
        price          Decimal64(2),
        user_session   UUID,
        _processed_time DateTime('UTC') DEFAULT now(),
        _source_system LowCardinality(String)
    )
    ENGINE = ReplacingMergeTree(_processed_time)
    PARTITION BY toYYYYMM(event_date)
    ORDER BY (event_type, user_id, product_id, event_time, user_session)
    TTL _processed_time + INTERVAL 3 YEAR DELETE
    COMMENT 'Очищенный слой'
    """,
    "CREATE TABLE IF NOT EXISTS dlq.events_logs AS bronze.events_logs",
    """
    CREATE TABLE IF NOT EXISTS silver.excluded_users (
        user_id UInt64,
        reason LowCardinality(String)
    ) ENGINE = MergeTree() ORDER BY user_id
    """,
    """
    CREATE TABLE IF NOT EXISTS silver.products_dim (
        product_id UInt64,
        category_id UInt64,
        category_code LowCardinality(String),
        brand LowCardinality(String)
    ) ENGINE = ReplacingMergeTree() ORDER BY product_id
    """,
]

EMPTY_SESSION = "toUUID('00000000-0000-0000-0000-000000000000')"

VALID_EVENT = f"""
    b.event_time > toDateTime(0, 'UTC')
    AND b.user_id > 0 AND b.product_id > 0 AND b.category_id > 0
    AND b.user_session != {EMPTY_SESSION}
    AND b._source_system != ''
    AND lowerUTF8(trimBoth(b.event_type)) IN ('view', 'cart', 'purchase')
    AND b.price >= 0
    AND (lowerUTF8(trimBoth(b.event_type)) != 'purchase' OR b.price > 0)
"""

MOVING_TO_SILVER = [
    f"""
    CREATE MATERIALIZED VIEW IF NOT EXISTS etl.mv_bronze_to_silver_events_logs
    TO silver.events_logs AS
    SELECT
        toDate(b.event_time) AS event_date,
        b.event_time AS event_time,
        b.user_id AS user_id,
        b.product_id AS product_id,
        b.category_id AS category_id,
        lowerUTF8(trimBoth(b.event_type)) AS event_type,
        coalesce(nullIf(lowerUTF8(trimBoth(b.category_code)), ''), 'unknown') AS category_code,
        coalesce(nullIf(lowerUTF8(trimBoth(b.brand)), ''), 'unknown') AS brand,
        b.price AS price,
        b.user_session AS user_session,
        now('UTC') AS _processed_time,
        b._source_system AS _source_system
    FROM bronze.events_logs AS b
    WHERE {VALID_EVENT}
    """,
    f"""
    CREATE MATERIALIZED VIEW IF NOT EXISTS etl.mv_bronze_to_dlq_events_logs
    TO dlq.events_logs AS
    SELECT
        event_time, user_id, product_id, category_id, event_type, category_code,
        brand, price, user_session, _ingestion_time, _source_system
    FROM bronze.events_logs AS b
    WHERE NOT ({VALID_EVENT})
    """,
]

GOLD_DDL = [
    "CREATE DATABASE IF NOT EXISTS gold",
    """
    CREATE TABLE IF NOT EXISTS gold.user_channels (
        user_id          UInt64,
        acquisition_date Date,
        channel          LowCardinality(String)
    ) ENGINE = MergeTree() ORDER BY user_id
    """,
    """
    CREATE TABLE IF NOT EXISTS gold.channel_spend (
        date              Date,
        channel           LowCardinality(String),
        spend             Float64,
        gross_margin_rate Float64
    ) ENGINE = MergeTree() ORDER BY (channel, date)
    """,
    """
    CREATE TABLE IF NOT EXISTS gold.cohort_retention (
        cohort       Date,
        month_index  UInt8,
        active_users UInt64,
        buyers       UInt64
    ) ENGINE = MergeTree() ORDER BY (cohort, month_index)
    """
]

def create_tables():
    client = get_client()
    for query in BRONZE_DDL + SILVER_DDL + MOVING_TO_SILVER + GOLD_DDL:
        client.command(query)
    print("tables: ok (Bronze, Silver, Gold)", flush=True)


# 2. Загрузка Bronze
FILE_STRUCTURE = (
    "event_time String, event_type String, product_id UInt64, category_id UInt64, "
    "category_code Nullable(String), brand Nullable(String), price String, "
    "user_id UInt64, user_session Nullable(String)"
)

INSERT_FROM_FILE_SQL = f"""
INSERT INTO bronze.events_logs (
    event_time, event_type, product_id, category_id, category_code, brand,
    price, user_id, user_session, _source_system
)
SELECT
    coalesce(parseDateTimeBestEffortOrNull(event_time, 'UTC'), toDateTime(0, 'UTC')),
    event_type,
    product_id,
    category_id,
    ifNull(category_code, ''),
    ifNull(brand, ''),
    toDecimal64OrDefault(price, 2, toDecimal64(-1, 2)),
    user_id,
    coalesce(toUUIDOrNull(ifNull(user_session, '')), {EMPTY_SESSION}),
    _file
FROM file(%(name)s, 'CSVWithNames', '{FILE_STRUCTURE}')
"""


def load_csv():
    names = sorted({os.path.basename(path) for path in glob.glob(DATA_GLOB) if os.path.isfile(path)})
    if not names:
        raise SystemExit(f"Нет файлов по маске {DATA_GLOB}")

    client = get_client()
    # Полная перезагрузка. Silver и DLQ наполняются при вставке в Bronze.
    for table in ("bronze.events_logs", "silver.events_logs", "dlq.events_logs"):
        client.command(f"TRUNCATE TABLE {table} SYNC")
    for name in names:
        print("loading", name, flush=True)
        client.command(INSERT_FROM_FILE_SQL, parameters={"name": name}, settings={"async_insert": 0})

    total = client.command("SELECT count() FROM bronze.events_logs")
    print("events total:", f"{int(total):,}", flush=True)


# 3. Справочник товаров и правила аномальной активности
SILVER_INSERTS = (
    """
    INSERT INTO silver.excluded_users (user_id, reason)
    SELECT DISTINCT user_id, 'high_daily_frequency'
    FROM (
        SELECT user_id, toDate(event_time) AS event_date
        FROM bronze.events_logs
        WHERE user_id > 0 AND event_time > toDateTime(0, 'UTC')
        GROUP BY user_id, event_date
        HAVING count() > 1000
    )
    SETTINGS max_bytes_before_external_group_by = 1000000000
    """,
    f"""
    INSERT INTO silver.excluded_users (user_id, reason)
    SELECT DISTINCT user_id, 'inhuman_session_speed'
    FROM (
        SELECT user_id, user_session
        FROM bronze.events_logs
        WHERE user_id > 0 AND user_session != {EMPTY_SESSION} AND event_time > toDateTime(0, 'UTC')
        GROUP BY user_id, user_session
        HAVING count() > 50 AND dateDiff('second', min(event_time), max(event_time)) < 60
    )
    SETTINGS max_bytes_before_external_group_by = 1000000000
    """,
    """
    INSERT INTO silver.products_dim (product_id, category_id, category_code, brand)
    SELECT
        product_id,
        latest.1 AS category_id,
        latest.2 AS category_code,
        latest.3 AS brand
    FROM (
        SELECT
            product_id,
            argMax(
                tuple(category_id, category_code, brand),
                tuple(event_time, category_id, category_code, brand)
            ) AS latest
        FROM silver.events_logs FINAL
        GROUP BY product_id
    )
    SETTINGS max_bytes_before_external_group_by = 1000000000
    """,
)


def build_silver_layer():
    client = get_client()
    for table in ("silver.excluded_users", "silver.products_dim"):
        client.command(f"TRUNCATE TABLE {table}")
    for query in SILVER_INSERTS:
        client.command(query)
    print("Silver layer: завершен", flush=True)


# 4. Gold Layer: Каналы
USER_CHANNELS_SQL = """
INSERT INTO gold.user_channels
SELECT
    user_id,
    acquisition_date,
    multiIf(
        buyer = 1,
            multiIf(r < 0.30, 'organic_search', r < 0.50, 'referral',
                    r < 0.70, 'email',          r < 0.90, 'paid_search', 'social'),
            multiIf(r < 0.20, 'organic_search', r < 0.25, 'referral',
                    r < 0.35, 'email',          r < 0.70, 'paid_search', 'social')
    ) AS channel
FROM (
    SELECT
        user_id,
        toDate(min(event_time)) AS acquisition_date,
        countIf(event_type = 'purchase' AND price > 0) > 0 AS buyer,
        (cityHash64(user_id, 'channel_salt') % 10000) / 10000 AS r
    FROM silver.events_logs FINAL
    LEFT ANTI JOIN silver.excluded_users USING (user_id)
    GROUP BY user_id
)
SETTINGS max_bytes_before_external_group_by = 1000000000
"""

def build_user_channels():
    client = get_client()
    client.command("TRUNCATE TABLE gold.user_channels")
    client.command(USER_CHANNELS_SQL)
    print("user_channels: ok", flush=True)
    print(client.query_df(
        "SELECT channel, count() AS users FROM gold.user_channels "
        "GROUP BY channel ORDER BY users DESC"
    ).to_string(index=False))


# 5. Gold Layer: Расходы
CHANNEL_PARAMS = {
    "paid_search":    (0.40, 0.22),
    "social":         (0.30, 0.20),
    "email":          (0.05, 0.28),
    "referral":       (0.10, 0.25),
    "organic_search": (0.15, 0.30),
}
MARKETING_SHARE_OF_REVENUE = 0.0875

def build_channel_spend():
    client = get_client()
    rng = np.random.default_rng(SEED)

    first_day, last_day = client.query(
        "SELECT toDate(minOrNull(event_time)), toDate(maxOrNull(event_time)) "
        "FROM silver.events_logs"
    ).first_row
    if first_day is None:
        client.command("TRUNCATE TABLE gold.channel_spend")
        print("channel_spend rows: 0", flush=True)
        return

    days = pd.date_range(first_day, last_day, freq="D")
    revenue = float(client.command(
        "SELECT sum(toFloat64(price)) FROM silver.events_logs FINAL "
        "LEFT ANTI JOIN silver.excluded_users USING (user_id) "
        "WHERE event_type = 'purchase' AND price > 0"
    ))
    daily_budget = MARKETING_SHARE_OF_REVENUE * revenue / days.size

    rows = []
    for ch, (share, margin) in CHANNEL_PARAMS.items():
        spend = daily_budget * share * rng.lognormal(0, 0.15, days.size)
        m = np.clip(margin + rng.normal(0, 0.01, days.size), 0.05, 0.6)
        rows.append(pd.DataFrame({
            "date": days.date, "channel": ch,
            "spend": spend.round(2), "gross_margin_rate": m.round(4),
        }))
    df = pd.concat(rows, ignore_index=True)

    client.command("TRUNCATE TABLE gold.channel_spend")
    client.insert_df("gold.channel_spend", df)
    print("channel_spend rows:", len(df), flush=True)


# 6. Gold Layer: Когорты
COHORTS_SQL = """
INSERT INTO gold.cohort_retention
WITH monthly_activity AS (
    SELECT
        user_id,
        toStartOfMonth(event_time) AS event_month,
        max(event_type = 'purchase' AND price > 0) AS bought
    FROM silver.events_logs FINAL
    LEFT ANTI JOIN silver.excluded_users USING (user_id)
    GROUP BY user_id, event_month
), histories AS (
    SELECT
        min(event_month) AS cohort,
        groupArray(tuple(event_month, bought)) AS activity
    FROM monthly_activity
    GROUP BY user_id
)
SELECT
    cohort,
    toUInt8(dateDiff('month', cohort, month_activity.1)) AS month_index,
    count() AS active_users,
    sum(month_activity.2) AS buyers
FROM histories
ARRAY JOIN activity AS month_activity
GROUP BY cohort, month_index
SETTINGS max_bytes_before_external_group_by = 1000000000
"""

def build_cohorts():
    client = get_client()
    client.command("TRUNCATE TABLE gold.cohort_retention")
    client.command(COHORTS_SQL)
    print("cohorts: ok", flush=True)
    print(client.query_df(
        "SELECT cohort, month_index, active_users, buyers "
        "FROM gold.cohort_retention ORDER BY cohort, month_index LIMIT 15"
    ).to_string(index=False))


# 7. Аналитические представления Gold
VIEWS = [
    """
    CREATE OR REPLACE VIEW gold.v_channel_daily AS
    SELECT
        s.date AS date, s.channel AS channel,
        s.spend AS spend,
        s.gross_margin_rate AS gross_margin_rate,
        coalesce(u.new_users, 0) AS new_users
    FROM gold.channel_spend AS s
    LEFT JOIN (
        SELECT acquisition_date AS date, channel, count() AS new_users
        FROM gold.user_channels GROUP BY date, channel
    ) AS u USING (date, channel)
    """,
    """
    CREATE OR REPLACE VIEW gold.v_cohort_retention AS
    SELECT
        formatDateTime(r.cohort, '%Y-%m') AS cohort_month,
        r.cohort AS cohort,
        r.month_index AS month_index,
        r.active_users AS active_users,
        r.buyers AS buyers,
        z.cohort_size AS cohort_size,
        r.active_users / z.cohort_size AS retention,
        r.buyers / z.cohort_size AS purchase_retention
    FROM gold.cohort_retention AS r
    INNER JOIN (
        SELECT cohort, active_users AS cohort_size
        FROM gold.cohort_retention WHERE month_index = 0
    ) AS z USING (cohort)
    """,
    """
    CREATE OR REPLACE VIEW gold.v_channel_unit_economics AS
    SELECT
        c.channel AS channel,
        c.users AS users,
        sp.spend AS spend,
        sp.spend / c.users AS cac,
        r.revenue AS revenue,
        r.revenue * sp.avg_margin AS gross_margin,
        r.revenue * sp.avg_margin / c.users AS ltv,
        (r.revenue * sp.avg_margin) / nullIf(sp.spend, 0) AS ltv_cac,
        r.buyers / c.users AS conversion_to_purchase,
        r.revenue * sp.avg_margin - sp.spend AS profit
    FROM (SELECT channel, count() AS users FROM gold.user_channels GROUP BY channel) AS c
    LEFT JOIN (
        SELECT channel, sum(spend) AS spend, avg(gross_margin_rate) AS avg_margin
        FROM gold.channel_spend GROUP BY channel
    ) AS sp USING (channel)
    LEFT JOIN (
        SELECT uc.channel AS channel,
               sum(toFloat64(e.price)) AS revenue,
               uniqExact(e.user_id) AS buyers
        FROM silver.events_logs AS e FINAL
        INNER JOIN gold.user_channels AS uc USING (user_id)
        WHERE e.event_type = 'purchase' AND e.price > 0
        GROUP BY channel
    ) AS r USING (channel)
    """,
]

def build_views():
    client = get_client()
    for q in VIEWS:
        client.command(q)
    print("views: ok", flush=True)
    print(client.query_df(
        "SELECT * FROM gold.v_channel_unit_economics ORDER BY ltv_cac DESC"
    ).to_string(index=False))


# CLI
STEPS = {
    "tables": create_tables,
    "load": load_csv,
    "silver": build_silver_layer,
    "channels": build_user_channels,
    "spend": build_channel_spend,
    "cohorts": build_cohorts,
    "views": build_views,
}

if __name__ == "__main__":
    steps = sys.argv[1:] or list(STEPS)
    unknown = [s for s in steps if s not in STEPS]
    if unknown:
        raise SystemExit(f"Неизвестные шаги: {unknown}. Доступны: {list(STEPS)}")

    for s in steps:
        print(f"\n--- Запуск: {s} ---", flush=True)
        STEPS[s]()

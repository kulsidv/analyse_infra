'''
КАК ЗАПУСКАТЬ:
docker exec -it dwh_prefect_cli bash
cd /opt/prefect/etl_scripts

prefect deploy ./postgres-to-clickhouse.py:postgres_to_clickhouse \
    --name "postgres-to-clickhouse" \
    --pool "dwh-pool" \
    --cron "*/5 * * * *"
'''
import pandas as pd
from datetime import datetime, timedelta
from prefect import flow, task, get_run_logger
from sqlalchemy import create_engine
import clickhouse_connect  # ← Тот же, что в твоём исходнике!


# PostgreSQL (из твоего docker-compose)
PG_CONNECTION_STRING = "postgresql+psycopg2://postgres:123456@postgres:5432/practice"
PG_TABLE = "user_payments"

# ClickHouse (HTTP порт 8123 для clickhouse_connect)
CH_HOST = "clickhouse"
CH_PORT = 8123  # ← HTTP, не 9000!
CH_USER = "admin"
CH_PASSWORD = "12345678"

# Диапазон дат для бэкафилла
BACKFILL_START = datetime(2022, 6, 30)
BACKFILL_END = datetime(2022, 7, 26)


# =====================================================
# ТАСКИ (аналог PythonOperator)
# =====================================================

@task(log_prints=True)
def get_next_unprocessed_date() -> str | None:
    """Определяет следующую дату для обработки"""
    logger = get_run_logger()
    client = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD
    )
    
    try:
        result = client.query("SELECT max(toDate(date)) FROM raw.user_payments")
        last_date = result.result_rows[0][0] if result.result_rows else None
        
        if not last_date or last_date.year < 2000:
            next_date = BACKFILL_START.date()
        else:
            next_date = last_date + timedelta(days=1)
    except Exception as e:
        logger.warning(f"Не удалось прочитать дату: {e}. Начинаем с начала.")
        next_date = BACKFILL_START.date()
    
    if next_date > BACKFILL_END.date():
        logger.info(f"🎉 Все даты до {BACKFILL_END.date()} уже обработаны!")
        return None
    
    date_str = next_date.strftime("%Y-%m-%d")
    logger.info(f"📅 Следующая дата: {date_str}")
    return date_str


@task(log_prints=True)
def load_from_postgres_to_tmp(execution_date: str) -> int:
    """
    Читает из PostgreSQL и вставляет в ClickHouse TMP.
    Ключевое: явный порядок колонок через column_names!
    """
    logger = get_run_logger()
    
    # 1. Читаем из PostgreSQL
    logger.info(f"📥 Читаем из PostgreSQL за {execution_date}")
    engine = create_engine(PG_CONNECTION_STRING)
    
    query = f"SELECT * FROM {PG_TABLE} WHERE date = '{execution_date}'"
    df = pd.read_sql(query, engine)
    engine.dispose()
    
    if df.empty:
        logger.warning(f"⚠️ Нет данных за {execution_date}")
        return 0
    
    logger.info(f"✅ Прочитано {len(df)} строк")
    
    # 🔧 2. ЯВНЫЙ ПОРЯДОК КОЛОНОК (должен точно совпадать с CREATE TABLE tmp.user_payments!)
    ch_columns = [
        "date", "timestamp", "user_client_id", "item", "price", 
        "quantity", "amount", "discount", "order_id", "status"
    ]
    
    # Переупорядочиваем DataFrame и отбрасываем лишние колонки, если есть
    df = df[ch_columns]
    
    # 🔧 3. Конвертируем datetime в строки ТОЛЬКО если в ClickHouse эти колонки — String
    # (в tmp.user_payments date и timestamp — String, поэтому конвертируем)
    df["date"] = df["date"].astype(str)
    df["timestamp"] = df["timestamp"].astype(str)
    
    # 🔧 4. Заменяем NaN на None для всех колонок
    df = df.where(pd.notnull(df), None)
    
    # 5. Вставляем через insert_df с явным указанием колонок
    logger.info(f"📤 Загружаю в tmp.{PG_TABLE}...")
    
    ch_client = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD
    )
    
    ch_client.insert_df(
        f"tmp.{PG_TABLE}",
        df,
        column_names=ch_columns  # ← Ключевой параметр!
    )
    
    logger.info(f"✅ Загружено {len(df)} строк в TMP")
    return len(df)


@task(log_prints=True)
def move_tmp_to_raw(execution_date: str):
    """Перекладывает данные из TMP в RAW с типизацией"""
    logger = get_run_logger()
    client = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD
    )
    
    logger.info(f"🔄 TMP → RAW за {execution_date}")
    
    client.command(f"""
        INSERT INTO raw.user_payments
        SELECT 
            toDateTime(date) as date,
            toDateTime(timestamp) as timestamp,
            user_client_id,
            item,
            price,
            quantity,
            amount,
            discount,
            order_id,
            status,
            now() as insert_time,
            cityHash64(*) as hash
        FROM tmp.user_payments
        WHERE date = '{execution_date}'
    """)
    
    logger.info("✅ Данные в RAW")


# =====================================================
# ГЛАВНЫЙ FLOW
# =====================================================

@flow(name="postgres-to-clickhouse", log_prints=True)
def postgres_to_clickhouse():
    """
    Запускается по расписанию. Обрабатывает одну дату за раз.
    """
    logger = get_run_logger()
    logger.info("🚀 Запуск ETL PostgreSQL → ClickHouse")
    
    execution_date = get_next_unprocessed_date()
    if not execution_date:
        logger.info("✨ Всё обработано!")
        return
    
    rows = load_from_postgres_to_tmp(execution_date)
    if rows == 0:
        logger.info("⚠️ Нет данных, пропускаем")
        return
    
    move_tmp_to_raw(execution_date)
    
    logger.info(f"🎉 Готово за {execution_date}! Витрины обновятся сами.")


if __name__ == "__main__":
    # Для ручного теста
    postgres_to_clickhouse()
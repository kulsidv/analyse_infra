'''
КАК ЗАПУСКАТЬ:
docker exec -it dwh_prefect_cli bash
cd /opt/prefect/etl_scripts

prefect deploy ./parquet-to-clickhouse.py:minio_to_clickhouse \
    --name "minio-to-clickhouse" \
    --pool "dwh-pool" \
    --cron "*/5 * * * *"

после сохранения конфига:
prefect deploy -n minio-to-clickhouse
'''

from datetime import datetime, timedelta
from prefect import flow, task, get_run_logger
from prefect.blocks.system import Secret
from clickhouse_driver import Client
from minio import Minio
from minio.error import S3Error
import re


MINIO_ENDPOINT = "minio:9000"
MINIO_ENDPOINT_HTTP = "http://minio:9000"
MINIO_ROOT_USER = Secret.load("minio-root-user")
MINIO_ROOT_PASSWORD = Secret.load("minio-root-password")
PARQUET_BUCKET = "data-lake"

CH_HOST = "clickhouse"
CH_PORT = 9000
CH_USER = "admin"
CH_PASSWORD = "12345678"

BACKFILL_START = datetime(2022, 6, 30)
BACKFILL_END = datetime(2022, 7, 26)


def get_minio_client() -> Minio:
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ROOT_USER.get(),
        secret_key=MINIO_ROOT_PASSWORD.get(),
        secure=False
    )


def get_clickhouse_client() -> Client:
    return Client(
        host=CH_HOST, port=CH_PORT, user=CH_USER,
        password=CH_PASSWORD, database="tmp"
    )


@task(log_prints=True)
def get_available_dates_in_minio() -> set[str]:
    """
    Сканирует бакет MinIO и возвращает множество дат, 
    для которых есть parquet-файлы.
    Парсит дату из имени файла (формат: YYYY-MM-DD-site-visits.parquet).
    """
    logger = get_run_logger()
    client = get_minio_client()
    
    if not client.bucket_exists(PARQUET_BUCKET):
        raise ValueError(f"Bucket '{PARQUET_BUCKET}' not found")
    
    objects = client.list_objects(PARQUET_BUCKET, recursive=True)
    
    dates = set()
    # Регулярка для извлечения даты из имени файла
    date_pattern = re.compile(r"(\d{4}-\d{2}-\d{2})")
    
    for obj in objects:
        if not obj.object_name.endswith(".parquet"):
            continue
        match = date_pattern.search(obj.object_name)
        if match:
            date_str = match.group(1)
            # Проверяем, что дата в пределах диапазона бэкафилла
            try:
                date_obj = datetime.strptime(date_str, "%Y-%m-%d").date()
                if BACKFILL_START.date() <= date_obj <= BACKFILL_END.date():
                    dates.add(date_str)
            except ValueError:
                continue
    
    logger.info(f"📦 Найдено {len(dates)} parquet-файлов в MinIO в диапазоне бэкафилла")
    return dates


@task(log_prints=True)
def get_processed_dates_in_raw() -> set[str]:
    """Возвращает множество дат, которые уже загружены в RAW слой."""
    logger = get_run_logger()
    client = get_clickhouse_client()
    
    try:
        result = client.execute("SELECT DISTINCT toDate(date) FROM raw.site_visits")
        dates = {str(row[0]) for row in result if row[0]}
        logger.info(f"📊 В RAW уже загружено {len(dates)} дат")
        return dates
    except Exception as e:
        logger.warning(f"Не удалось прочитать даты из raw: {e}. Считаем, что RAW пуст.")
        return set()


@task(log_prints=True)
def get_next_date_to_process() -> str | None:
    """
    Находит следующую дату для обработки:
    - Берёт даты, которые ЕСТЬ в MinIO
    - Вычитает даты, которые УЖЕ в RAW
    - Возвращает первую из оставшихся
    """
    logger = get_run_logger()
    
    available = get_available_dates_in_minio()
    processed = get_processed_dates_in_raw()
    
    # Разница: то, что есть в MinIO, но ещё не в RAW
    to_process = sorted(available - processed)
    
    if not to_process:
        logger.info("🎉 Все доступные parquet-файлы уже загружены в RAW!")
        return None
    
    next_date = to_process[0]
    logger.info(f"📅 Следующая дата для обработки: {next_date}")
    logger.info(f"📋 Осталось обработать: {len(to_process)} дат")
    return next_date


@task(log_prints=True)
def get_parquet_key_for_date(execution_date: str) -> str:
    """Возвращает ключ parquet-файла для конкретной даты."""
    client = get_minio_client()
    parquet_key = f"{execution_date}-site-visits.parquet"
    
    try:
        client.stat_object(PARQUET_BUCKET, parquet_key)
        return parquet_key
    except S3Error:
        raise FileNotFoundError(f"Parquet файл не найден: {parquet_key}")


@task(log_prints=True)
def load_parquet_to_tmp_via_s3(execution_date: str, parquet_key: str):
    logger = get_run_logger()
    client = get_clickhouse_client()
    
    parquet_url = f"{MINIO_ENDPOINT_HTTP}/{PARQUET_BUCKET}/{parquet_key}"
    logger.info(f"📥 Загружаю в TMP через s3(): {parquet_url}")
    
    client.execute(f"""
        INSERT INTO tmp.site_visits
        SELECT * FROM s3(
            '{parquet_url}',
            '{MINIO_ROOT_USER.get()}',
            '{MINIO_ROOT_PASSWORD.get()}',
            'Parquet'
        )
    """)
    
    result = client.execute(f"SELECT count() FROM tmp.site_visits WHERE date = '{execution_date}'")
    count = result[0][0]
    logger.info(f"✅ Загружено {count} строк в tmp.site_visits за {execution_date}")


@task(log_prints=True)
def move_tmp_to_raw_with_typing(execution_date: str):
    logger = get_run_logger()
    client = get_clickhouse_client()
    
    logger.info(f"🔄 Перекладываю TMP → RAW за {execution_date}")
    
    client.execute(f"""
        INSERT INTO raw.site_visits
        SELECT 
            toDateTime(date) as date,
            toDateTime(timestamp) as timestamp,
            user_client_id,
            action_type,
            placement_type,
            placement_id,
            user_visit_url, 
            now() as insert_time,
            cityHash64(*) as hash
        FROM tmp.site_visits
        WHERE date = '{execution_date}'
    """)
    
    logger.info("✅ Данные перемещены в raw.site_visits")


@flow(name="minio-to-clickhouse", log_prints=True)
def minio_to_clickhouse():
    logger = get_run_logger()
    logger.info("🚀 Запуск ETL MinIO → ClickHouse")
    
    # 1. Находим следующую дату (только из реально существующих файлов!)
    execution_date = get_next_date_to_process()
    if not execution_date:
        logger.info("✨ Все доступные данные обработаны. Завершаю работу.")
        return
    
    # 2. Получаем ключ файла (теперь точно знаем, что он есть)
    parquet_key = get_parquet_key_for_date(execution_date)
    
    # 3. Загружаем в TMP через s3()
    load_parquet_to_tmp_via_s3(execution_date, parquet_key)
    
    # 4. Перекладываем в RAW с типизацией
    move_tmp_to_raw_with_typing(execution_date)
    
    logger.info(f"🎉 ETL за {execution_date} завершён! Витрины обновятся автоматически.")


if __name__ == "__main__":
    minio_to_clickhouse()
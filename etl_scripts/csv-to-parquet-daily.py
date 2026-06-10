'''
КАК ЗАПУСТИТЬ:
docker exec -it dwh_prefect_cli bash
cd /opt/prefect/etl_scripts

prefect deploy ./csv-to-parquet-daily.py:scheduled_csv_to_parquet_flow \
    --name "daily-csv-to-parquet" \
    --pool "dwh-pool" \
    --cron "*/5 * * * *"

после этой команды можно уже использовать 
prefect deploy -n daily-csv-to-parquet (если сохранила конфиг)
'''
import io
import time
import pandas as pd
from minio import Minio
from minio.error import S3Error
from prefect import task, flow, get_run_logger
from prefect.blocks.system import Secret

ENDPOINT = "minio:9000"
MINIO_ROOT_USER = Secret.load("minio-root-user")
MINIO_ROOT_PASSWORD = Secret.load("minio-root-password")

SOURCE_BUCKET = "clicks-data"
TARGET_BUCKET = "data-lake"


def get_minio_client() -> Minio:
    """Вспомогательная функция для создания клиента MinIO"""
    return Minio(
        ENDPOINT,
        access_key=MINIO_ROOT_USER.get(),
        secret_key=MINIO_ROOT_PASSWORD.get(),
        secure=False
    )


@task(log_prints=True)
def list_csv_objects() -> list[str]:
    """Получает список всех CSV файлов из исходного бакета"""
    client = get_minio_client()
    
    try:
        if not client.bucket_exists(SOURCE_BUCKET):
            raise ValueError(f"Source bucket '{SOURCE_BUCKET}' not found")

        objects = client.list_objects(SOURCE_BUCKET, recursive=True)
        file_names = [
            obj.object_name
            for obj in objects
            if obj.object_name.endswith('.csv')
        ]

        if not file_names:
            raise FileNotFoundError(f"No CSV files found in '{SOURCE_BUCKET}'")

        print(f"✅ Found {len(file_names)} CSV files in '{SOURCE_BUCKET}'")
        print(f"First 5 files: {file_names[:5]}")
        
        return sorted(file_names)  # Сортируем для предсказуемого порядка

    except S3Error as e:
        print(f"❌ MinIO S3 error: {e}")
        raise


@task(log_prints=True)
def read_single_csv_from_minio(file_name: str) -> pd.DataFrame:
    """Читает один CSV файл из MinIO и возвращает DataFrame"""
    client = get_minio_client()
    
    print(f"📖 Reading file: {file_name}")
    
    try:
        response = client.get_object(SOURCE_BUCKET, file_name)
        df = pd.read_csv(io.BytesIO(response.read()))
        print(f"✅ Loaded {len(df)} rows from {file_name}")
        return df
        
    except S3Error as e:
        print(f"❌ Error reading {file_name}: {e}")
        raise
    finally:
        if 'response' in locals():
            response.close()
            response.release_conn()
    

@task(log_prints=True)
def upload_parquet_to_minio(df: pd.DataFrame, source_file_name: str) -> str:
    """
    Сохраняет DataFrame как Parquet в целевой бакет.
    Имя файла берется из исходного CSV (без расширения).
    
    Пример: '2022-06-30-clicks.csv' → '2022-06-30.parquet'
    """
    client = get_minio_client()
    
    # Создаем бакет, если его нет
    if not client.bucket_exists(TARGET_BUCKET):
        client.make_bucket(TARGET_BUCKET)
        print(f"📦 Created target bucket: {TARGET_BUCKET}")

    # Формируем имя Parquet файла
    # Берем имя исходного файла, убираем расширение .csv, добавляем .parquet
    parquet_name = source_file_name.replace('.csv', '.parquet')
    
    print(f"💾 Saving Parquet: {parquet_name}")
    
    try:
        # Конвертируем DataFrame в Parquet
        parquet_bytes = df.to_parquet(engine='pyarrow', index=False)
        
        # Загружаем в MinIO
        client.put_object(
            TARGET_BUCKET,
            parquet_name,
            io.BytesIO(parquet_bytes),
            len(parquet_bytes),
            content_type='application/octet-stream'
        )
        
        print(f"✅ Saved {parquet_name} ({len(df)} rows, {len(parquet_bytes)} bytes)")
        return parquet_name
        
    except S3Error as e:
        print(f"❌ Error uploading {parquet_name}: {e}")
        raise


@flow(name="scheduled-csv-to-parquet", log_prints=True)
def scheduled_csv_to_parquet_flow():
    """
    Запускается по расписанию. 
    Находит первый необработанный файл, обрабатывает его и завершается.
    """
    logger = get_run_logger()
    
    # 1. Получаем список всех CSV
    all_csv = list_csv_objects()
    
    # 2. Получаем список уже обработанных (Parquet файлы в TARGET_BUCKET)
    client = get_minio_client()
    try:
        if client.bucket_exists(TARGET_BUCKET):
            objects = client.list_objects(TARGET_BUCKET, recursive=True)
            processed = [
                obj.object_name.replace('.parquet', '.csv') 
                for obj in objects if obj.object_name.endswith('.parquet')
            ]
            logger.info(f"Уже обработано {len(processed)} файлов")
        else:
            processed = []
            logger.info("Целевой бакет пуст или не создан")
    except S3Error as e:
        logger.error(f"Ошибка чтения {TARGET_BUCKET}: {e}")
        processed = []
    
    # 3. Находим необработанные
    unprocessed = [f for f in all_csv if f not in processed]
    
    if not unprocessed:
        logger.info("🎉 Все доступные файлы уже обработаны! Жду появления новых.")
        return

    # 4. Берем ТОЛЬКО ПЕРВЫЙ необработанный файл
    next_file = unprocessed[0]
    logger.info(f"Следующий файл для обработки: {next_file}")

    # 5. Обрабатываем его (используем существующие задачи)
    df = read_single_csv_from_minio(next_file)
    parquet_name = upload_parquet_to_minio(df, next_file)
    
    logger.info(f"🏁 Обработка завершена: {next_file} -> {parquet_name}")


if __name__ == "__main__":
    # Для локального ручного теста (обработает ровно 1 файл)
    scheduled_csv_to_parquet_flow()
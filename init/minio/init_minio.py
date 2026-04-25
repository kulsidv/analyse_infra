from minio import Minio
import os, glob

client = Minio("minio:9000", access_key="admin", secret_key="12345678", secure=False)
bucket = "clicks-data"

if not client.bucket_exists(bucket):
    client.make_bucket(bucket)
    print(f"📦 Bucket '{bucket}' created")

files = glob.glob("/s3_files/*.csv")
for f in files:
    filename = os.path.basename(f)
    try:
        client.stat_object(bucket, filename)
        print(f"⏭️  Skip: {filename} (уже существует)")
    except:
        client.fput_object(bucket, filename, f)
        print(f"📤 Uploaded: {filename}")

print("✅ MinIO init done")

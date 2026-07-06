import json
import boto3
import os
from kafka import KafkaConsumer
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

AWS_ACCESS_KEY    = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY    = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION        = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET         = os.getenv("S3_BUCKET", "retailiq-datalake")
KAFKA_SERVERS     = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

s3 = boto3.client(
    "s3",
    aws_access_key_id=AWS_ACCESS_KEY,
    aws_secret_access_key=AWS_SECRET_KEY,
    region_name=AWS_REGION
)

def upload_batch_to_s3(batch, source, category, date_str):
    key = f"raw/products/source={source}/category={category}/date={date_str}/{datetime.utcnow().strftime('%H%M%S%f')}.json"
    body = "\n".join([json.dumps(p, ensure_ascii=False) for p in batch])
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/json"
    )
    print(f"Uploaded {len(batch)} records → s3://{S3_BUCKET}/{key}")

def run_consumer():
    consumer = KafkaConsumer(
        "raw.products",
        bootstrap_servers=KAFKA_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="s3-consumer",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=10000  # يوقف لو مفيش messages جديدة لـ 10 ثواني
    )

    print(f"Consumer started — reading from raw.products → s3://{S3_BUCKET}/raw/products/")

    # تجميع الـ messages في batches حسب source + category
    batches = {}
    total = 0

    for message in consumer:
        product = message.value
        source   = product.get("source", "unknown")
        category = product.get("category", "unknown")
        date_str = product.get("scraped_at", datetime.utcnow().isoformat())[:10]

        key = f"{source}_{category}_{date_str}"
        if key not in batches:
            batches[key] = []
        batches[key].append(product)
        total += 1

        # ارفع كل 100 record
        if len(batches[key]) >= 100:
            upload_batch_to_s3(batches[key], source, category, date_str)
            batches[key] = []

    # ارفع الباقي
    for key, batch in batches.items():
        if batch:
            parts    = key.split("_")
            source   = parts[0]
            category = parts[1]
            date_str = parts[2]
            upload_batch_to_s3(batch, source, category, date_str)

    print(f"Done! Total uploaded: {total} records")

if __name__ == "__main__":
    run_consumer()
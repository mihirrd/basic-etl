from kafka import KafkaConsumer
import json
from pyspark.sql import SparkSession
from pyspark.sql import Row

KAFKA_TOPIC = 'analytics'
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'

# 1️⃣ Start Spark
spark = SparkSession.builder.appName("KafkaJSON").getOrCreate()

# 2️⃣ Kafka consumer
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    auto_offset_reset='earliest',
    enable_auto_commit=True
)

batch = []
BATCH_SIZE = 10

for message in consumer:
    event = json.loads(message.value.decode('utf-8'))
    batch.append(Row(**event))

    if len(batch) >= BATCH_SIZE:
        df = spark.createDataFrame(batch)
        df.show(truncate=False)
        # process or write to Parquet here
        batch = []
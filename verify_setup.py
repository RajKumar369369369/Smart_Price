import os
import time
import pandas as pd
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from sqlalchemy import text, create_engine
from pyspark.sql import SparkSession

def test_postgres():
    print("Testing Postgres connection...")
    engine = create_engine('postgresql+psycopg2://smartprice:password@localhost:5432/smartprice')
    with engine.connect() as conn:
        res = conn.execute(text("SELECT 1;"))
        assert res.fetchone()[0] == 1
    print("Postgres connection OK.")

def test_kafka():
    print("Testing Kafka...")
    topic_name = 'test_topic'
    
    # Try creating topic (ignore if exists)
    try:
        admin = KafkaAdminClient(bootstrap_servers='localhost:9092')
        topic = NewTopic(name=topic_name, num_partitions=1, replication_factor=1)
        admin.create_topics([topic])
    except Exception as e:
        print(f"Topic creation info: {e}")
    
    producer = KafkaProducer(bootstrap_servers='localhost:9092')
    producer.send(topic_name, b'test message')
    producer.flush()
    
    consumer = KafkaConsumer(topic_name, bootstrap_servers='localhost:9092', 
                             auto_offset_reset='earliest', consumer_timeout_ms=5000)
    for msg in consumer:
        if msg.value == b'test message':
            print("Kafka produce/consume OK.")
            return
    raise Exception("Failed to consume test message from Kafka")

def test_spark():
    print("Testing Spark local parquet...")
    spark = SparkSession.builder.appName("TestSetup").master("local[1]").getOrCreate()
    df = spark.createDataFrame([{"id": 1, "val": "a"}, {"id": 2, "val": "b"}])
    test_path = "file://" + os.path.abspath("data/processed/test_parquet")
    df.write.mode("overwrite").parquet(test_path)
    
    df_read = spark.read.parquet(test_path)
    assert df_read.count() == 2
    print("Spark write/read OK.")
    spark.stop()

if __name__ == "__main__":
    test_postgres()
    time.sleep(2)  # give Kafka a moment if it just started
    test_kafka()
    test_spark()
    print("All environment tests passed!")

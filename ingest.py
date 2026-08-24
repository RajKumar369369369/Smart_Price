import os
from pyspark.sql import SparkSession

def ingest_data():
    spark = SparkSession.builder \
        .appName("SmartPrice-Ingestion") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
        
    print("Spark session created.")
    
    # Define file paths
    base_dir = "/home/rajkumar/SmartPrice"
    raw_dir = "file://" + os.path.join(base_dir, "data", "raw", "m5")
    
    files = {
        "calendar": "calendar.csv",
        "sell_prices": "sell_prices.csv",
        "sales_train": "sales_train_evaluation.csv" # Using evaluation as requested
    }
    
    for name, file_name in files.items():
        csv_path = "file://" + os.path.join(base_dir, file_name)
        parquet_path = os.path.join(raw_dir, name)
        
        print(f"Reading {csv_path}...")
        df = spark.read.csv(csv_path, header=True, inferSchema=True)
        
        print(f"Writing {name} to {parquet_path}...")
        df.write.mode("overwrite").parquet(parquet_path)
        
        print(f"{name} completed. Row count: {df.count()}")

    print("Data ingestion complete!")
    spark.stop()

if __name__ == "__main__":
    ingest_data()

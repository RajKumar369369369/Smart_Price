import os
import random
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as spark_max, sum as spark_sum
from sqlalchemy import create_engine, text

def seed_database():
    spark = SparkSession.builder \
        .appName("SmartPrice-DBSetup") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
        
    print("Spark session created for DB Setup.")
    
    base_dir = "/home/rajkumar/SmartPrice"
    processed_path = os.path.join(base_dir, "data", "processed", "sales_final")
    
    print(f"Reading processed data from file://{processed_path}...")
    df = spark.read.parquet("file://" + processed_path)
    
    # Get latest price and total historical sales per item-store
    # Since sell_price is relatively constant, we can just take max or the latest.
    # We will take max(sell_price) for simplicity.
    # We also need sum(sales) to weight probabilities.
    print("Aggregating initial data...")
    item_store_agg = df.groupBy("item_id", "store_id").agg(
        spark_max("sell_price").alias("latest_price"),
        spark_max("cost").alias("cost"),
        spark_sum("sales").alias("total_sales")
    ).collect()
    
    print(f"Connecting to Postgres to seed {len(item_store_agg)} items...")
    engine = create_engine('postgresql+psycopg2://smartprice:password@localhost:5432/smartprice')
    
    # Also we can write the item weights to a JSON file for the simulator to use, avoiding expensive Postgres joins on every emit.
    import json
    weights_dict = {}
    
    with engine.begin() as conn:
        # Clear tables just in case
        conn.execute(text("TRUNCATE TABLE current_stock CASCADE;"))
        conn.execute(text("TRUNCATE TABLE current_price CASCADE;"))
        
        for row in item_store_agg:
            item_id = row['item_id']
            store_id = row['store_id']
            sell_price = row['latest_price']
            total_sales = row['total_sales']
            
            # 1. Simulated starting stock: 50-500
            initial_stock = random.randint(50, 500)
            
            # 2. Insert into current_stock
            conn.execute(
                text("INSERT INTO current_stock (item_id, store_id, stock_count) VALUES (:i, :s, :c)"),
                {"i": item_id, "s": store_id, "c": initial_stock}
            )
            
            # 3. Insert into current_price
            if sell_price is None:
                sell_price = 1.99 # fallback
                
            conn.execute(
                text("INSERT INTO current_price (item_id, store_id, sell_price) VALUES (:i, :s, :p)"),
                {"i": item_id, "s": store_id, "p": float(sell_price)}
            )
            
            # Build weights dictionary
            if store_id not in weights_dict:
                weights_dict[store_id] = {}
            weights_dict[store_id][item_id] = float(total_sales) if total_sales is not None else 1.0

    # Save weights to json for the simulator
    weights_path = os.path.join(base_dir, "data", "processed", "sim_weights.json")
    with open(weights_path, "w") as f:
        json.dump(weights_dict, f)
        
    print(f"Database seeded and simulation weights saved to {weights_path}.")
    spark.stop()

if __name__ == "__main__":
    seed_database()

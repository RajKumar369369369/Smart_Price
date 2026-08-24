import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, rand, broadcast
from pyspark.sql.types import IntegerType

def run_etl():
    spark = SparkSession.builder \
        .appName("SmartPrice-ETL") \
        .master("local[*]") \
        .config("spark.driver.memory", "6g") \
        .config("spark.sql.shuffle.partitions", "10") \
        .getOrCreate()
        
    print("Spark session created for ETL.")
    
    base_dir = "/home/rajkumar/SmartPrice"
    raw_dir = "file://" + os.path.join(base_dir, "data", "raw", "m5")
    processed_dir = "file://" + os.path.join(base_dir, "data", "processed")
    
    print("Reading raw parquet files...")
    calendar = spark.read.parquet(os.path.join(raw_dir, "calendar"))
    sell_prices = spark.read.parquet(os.path.join(raw_dir, "sell_prices"))
    sales = spark.read.parquet(os.path.join(raw_dir, "sales_train"))
    
    print("Unpivoting sales data...")
    # Find all d_* columns
    d_cols = [c for c in sales.columns if c.startswith('d_')]
    
    # Create the stack expression string
    # e.g. "stack(1941, 'd_1', d_1, 'd_2', d_2, ...) as (d, sales)"
    stack_expr = f"stack({len(d_cols)}, " + ", ".join([f"'{c}', {c}" for c in d_cols]) + ") as (d, sales)"
    
    # We only keep identifier columns + the stacked columns
    id_cols = ['item_id', 'store_id', 'dept_id', 'cat_id', 'state_id']
    sales_long = sales.select(*id_cols, expr(stack_expr))
    
    # Clean up sales_long
    sales_long = sales_long.withColumn("sales", col("sales").cast(IntegerType()))
    # To save memory, we can drop null sales (before release) but M5 dataset doesn't have nulls, it has 0s.
    
    print("Joining with calendar...")
    # Broadcast calendar since it's very small
    sales_long = sales_long.join(broadcast(calendar), "d", "inner")
    
    print("Joining with sell_prices...")
    # Join on item_id, store_id, wm_yr_wk
    # Note: sell_prices might not have entries for all days if item wasn't released. Left join is safer.
    final_df = sales_long.join(
        sell_prices,
        ["item_id", "store_id", "wm_yr_wk"],
        "left"
    )
    
    print("Generating simulated cost field...")
    # cost = sell_price * uniform_random(0.55, 0.75) per item
    # We need this consistent per item_id, so we generate a lookup table first
    items = final_df.select("item_id").distinct()
    # Adding a simulated cost factor between 0.55 and 0.75
    # NOTE: This is simulated margin data.
    item_costs = items.withColumn("cost_factor", 0.55 + (rand(seed=42) * 0.20))
    
    final_df = final_df.join(item_costs, "item_id", "inner")
    final_df = final_df.withColumn("cost", col("sell_price") * col("cost_factor"))
    
    print("Writing processed data to parquet...")
    final_path = os.path.join(processed_dir, "sales_final")
    
    # Partitioning by store_id and year helps with downstream queries
    final_df.write.mode("overwrite") \
        .partitionBy("store_id", "year") \
        .parquet(final_path)
        
    print("ETL complete!")
    spark.stop()

if __name__ == "__main__":
    run_etl()

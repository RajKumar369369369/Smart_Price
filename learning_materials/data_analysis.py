import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct, count

def run_analysis():
    print("="*60)
    print(" SmartPrice Dataset Analysis (Learning Purpose) ")
    print("="*60)
    
    # Initialize PySpark
    spark = SparkSession.builder \
        .appName("DataLearning") \
        .master("local[*]") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")
    
    base_dir = "/home/rajkumar/SmartPrice"
    raw_sales_path = "file://" + os.path.join(base_dir, "m5-forecasting-accuracy", "sales_train_validation.csv")
    processed_sales_path = "file://" + os.path.join(base_dir, "data", "processed", "sales_final")
    
    # ---------------------------------------------------------
    # 1. RAW DATA ANALYSIS
    # ---------------------------------------------------------
    print("\n--- 1. RAW DATA STATS ---")
    raw_df = spark.read.csv(raw_sales_path, header=True, inferSchema=True)
    
    raw_rows = raw_df.count()
    raw_cols = len(raw_df.columns)
    
    print(f"Raw Data Rows (Data Points): {raw_rows}")
    print(f"Raw Data Columns: {raw_cols} (Notice how there are 1913 columns for days!)")
    
    # Analyze hierarchies
    stores = raw_df.select("store_id").distinct().count()
    cats = raw_df.select("cat_id").distinct().count()
    depts = raw_df.select("dept_id").distinct().count()
    items = raw_df.select("item_id").distinct().count()
    
    print(f"\nDistinct Stores: {stores}")
    print(f"Distinct Product Categories: {cats}")
    print(f"Distinct Departments: {depts}")
    print(f"Distinct Products (Total): {items}")
    
    print("\nProducts per Category:")
    raw_df.groupBy("cat_id").agg(countDistinct("item_id").alias("unique_items")).show()
    
    print("Products per Department:")
    raw_df.groupBy("dept_id").agg(countDistinct("item_id").alias("unique_items")).show()
    
    # ---------------------------------------------------------
    # 2. PROCESSED DATA ANALYSIS (After Unpivoting)
    # ---------------------------------------------------------
    print("\n--- 2. PROCESSED DATA STATS ---")
    processed_df = spark.read.parquet(processed_sales_path)
    
    proc_rows = processed_df.count()
    proc_cols = len(processed_df.columns)
    
    print(f"Processed Data Rows: {proc_rows:,} (Massive increase because we 'melted' the day columns!)")
    print(f"Processed Data Columns: {proc_cols} (Cleaned into a 'Long' format)")
    
    print("\nProcessed Schema:")
    processed_df.printSchema()
    
    spark.stop()

# =====================================================================
# THE TRANSFORMATION EXPLANATION (How we got here)
# =====================================================================
"""
HOW WE MADE THE FINAL DATA (THE JOINS):
1. MELTING (Unpivoting):
   The raw dataset had 1913 columns (`d_1` to `d_1913`). We used a PySpark 
   SQL `stack` expression to squash those columns down into rows. 
   1 row with 1913 columns -> became 1913 rows.
   This changed the ~30,000 raw rows into ~58 Million rows!

2. JOINING CALENDAR:
   We had a column called `day_id` (e.g. "d_1"). We did an INNER JOIN 
   with `calendar.csv` on this `day_id`. 
   Why? Because `calendar.csv` told us that "d_1" is actually "2011-01-29" 
   and gave us the week number (`wm_yr_wk`).

3. JOINING SELL PRICES:
   Now that we had the week number (`wm_yr_wk`), we did a LEFT JOIN with 
   `sell_prices.csv` using 3 keys: `item_id`, `store_id`, and `wm_yr_wk`.
   Why? To figure out exactly what price the item was being sold for on that specific day!

WHAT FEATURE ENGINEERING WAS USED:
Before feeding the data to the Machine Learning model, we needed to give the model 
"context" about the past. We used PySpark Window Functions (partitioned by item and store, 
ordered by date) to create:

1. Time-Series Lags: 
   We created columns like `lag_7` and `lag_28`. This explicitly tells the model: 
   "Hey, exactly 7 days ago, this item sold X units."

2. Rolling Statistics:
   We created `rolling_avg_7d` and `rolling_std_7d`. This calculates the average 
   sales over the past week. It tells the model the "momentum" or "trend" of an item.

3. Price Differences:
   We calculated the average historical price for an item, and then created a feature 
   showing how much the *current* price differs from the historical average. 
   This helps the model understand if the item is currently on a "discount" or "markup".

4. Categorical Indexing (VectorAssembler):
   ML models only understand numbers, not strings like "CA_1". We used `StringIndexer` 
   to turn strings into numerical IDs, and then squashed all features into a single 
   array called a "Vector" using `VectorAssembler`.
"""

if __name__ == "__main__":
    run_analysis()

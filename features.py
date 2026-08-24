import os
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import col, to_date, dayofweek, month, year, weekofyear, when, mean, stddev, sum as spark_sum, count, lead
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml import Pipeline

def build_features():
    spark = SparkSession.builder \
        .appName("SmartPrice-Features") \
        .master("local[*]") \
        .config("spark.driver.memory", "6g") \
        .config("spark.sql.shuffle.partitions", "10") \
        .getOrCreate()
        
    print("Spark session created for Feature Engineering.")
    
    base_dir = "/home/rajkumar/SmartPrice"
    processed_dir = "file://" + os.path.join(base_dir, "data", "processed")
    final_path = os.path.join(processed_dir, "sales_final")
    features_path = os.path.join(processed_dir, "features")
    
    print("Reading processed sales data...")
    df = spark.read.parquet(final_path)
    
    # 1. Date features (assuming 'date' column is available from calendar)
    # The calendar has 'date' string like '2011-01-29'. Let's ensure it's a date type.
    df = df.withColumn("date", to_date(col("date")))
    
    # Fill nulls for sell_price to 0 if any
    df = df.fillna(0.0, subset=["sell_price"])

    print("Computing window features...")
    # Define window for lag features
    w = Window.partitionBy("item_id", "store_id").orderBy("date")
    
    # Target: sales at t+1
    df = df.withColumn("target_sales", lead("sales", 1).over(w))
    
    # Lags (using lag function, but since it's just previous rows, we can just use lag)
    from pyspark.sql.functions import lag
    for l in [7, 14, 28]:
        df = df.withColumn(f"lag_{l}", lag("sales", l).over(w))
        
    # Rolling averages and standard deviations
    for w_size in [7, 14]:
        w_rolling = Window.partitionBy("item_id", "store_id").orderBy("date").rowsBetween(-w_size, -1)
        df = df.withColumn(f"rolling_avg_{w_size}", mean("sales").over(w_rolling))
        df = df.withColumn(f"rolling_std_{w_size}", stddev("sales").over(w_rolling))
        
    # Price features
    w_price_28 = Window.partitionBy("item_id", "store_id").orderBy("date").rowsBetween(-28, -1)
    df = df.withColumn("rolling_avg_price_28", mean("sell_price").over(w_price_28))
    df = df.withColumn("price_diff_from_avg", col("sell_price") - col("rolling_avg_price_28"))
    
    # Sparsity features
    # days_since_release = number of days since the first non-zero price or first occurrence
    # We can approximate by taking row_number over partition minus 1
    from pyspark.sql.functions import row_number
    w_unbounded = Window.partitionBy("item_id", "store_id").orderBy("date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    df = df.withColumn("days_since_release", row_number().over(w) - 1)
    
    # zero_sales_ratio_last_28d
    w_28 = Window.partitionBy("item_id", "store_id").orderBy("date").rowsBetween(-28, -1)
    df = df.withColumn("is_zero_sales", when(col("sales") == 0, 1).otherwise(0))
    df = df.withColumn("zero_sales_last_28d", spark_sum("is_zero_sales").over(w_28))
    df = df.withColumn("days_count_28d", count("sales").over(w_28))
    df = df.withColumn("zero_sales_ratio_last_28d", col("zero_sales_last_28d") / col("days_count_28d"))
    
    # Calendar features
    df = df.withColumn("day_of_week", dayofweek(col("date")))
    df = df.withColumn("week_of_year", weekofyear(col("date")))
    df = df.withColumn("is_weekend", when(col("day_of_week").isin([1, 7]), 1).otherwise(0))
    # Fill null events
    df = df.fillna("NoEvent", subset=["event_name_1", "event_type_1"])
    
    # Drop rows where target is null (the very last day for each item) or lags are null
    df = df.dropna(subset=["target_sales", "lag_28", "rolling_std_14", "rolling_avg_price_28", "zero_sales_ratio_last_28d"])
    
    print("Encoding categorical features...")
    cat_cols = ['item_id', 'store_id', 'dept_id', 'cat_id', 'state_id', 'event_name_1', 'event_type_1']
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in cat_cols]
    
    # Snap features (snap_CA, snap_TX, snap_WI) are likely already int or string. Cast to int if needed.
    for snap in ['snap_CA', 'snap_TX', 'snap_WI']:
        df = df.withColumn(snap, col(snap).cast(IntegerType()))
        df = df.fillna(0, subset=[snap])
        
    print("Assembling feature vector...")
    feature_cols = [f"{c}_idx" for c in cat_cols] + \
                   ['lag_7', 'lag_14', 'lag_28', 'rolling_avg_7', 'rolling_avg_14', 'rolling_std_7', 'rolling_std_14'] + \
                   ['day_of_week', 'month', 'year', 'week_of_year', 'is_weekend', 'snap_CA', 'snap_TX', 'snap_WI'] + \
                   ['sell_price', 'price_diff_from_avg', 'days_since_release', 'zero_sales_ratio_last_28d', 'cost']
                   
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="keep")
    
    pipeline = Pipeline(stages=indexers + [assembler])
    
    # We only train the pipeline indexers on the data
    # (In a real scenario, pipeline model should be saved, but here we just apply it and save the dataset)
    print("Fitting pipeline (this will take a while)...")
    pipeline_model = pipeline.fit(df)
    
    print("Transforming data...")
    final_features_df = pipeline_model.transform(df)
    
    # Save the pipeline model for later inference
    pipeline_model.write().overwrite().save("file://" + os.path.join(base_dir, "models", "feature_pipeline"))
    
    print("Writing features to parquet...")
    # Select only what we need for ML
    cols_to_keep = ["item_id", "store_id", "date", "features", "target_sales", "cost", "sell_price", "sales"]
    final_features_df.select(*cols_to_keep).write.mode("overwrite").partitionBy("store_id").parquet(features_path)
    
    print("Feature Engineering complete!")
    spark.stop()

if __name__ == "__main__":
    from pyspark.sql.types import IntegerType
    build_features()

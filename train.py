import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, abs as spark_abs, max as spark_max
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator

def run_training():
    spark = SparkSession.builder \
        .appName("SmartPrice-Training") \
        .master("local[*]") \
        .config("spark.driver.memory", "6g") \
        .getOrCreate()
        
    print("Spark session created for Model Training.")
    
    base_dir = "/home/rajkumar/SmartPrice"
    features_path = os.path.join(base_dir, "data", "processed", "features")
    model_save_path = os.path.join(base_dir, "models", "gbt_v1")
    
    # Ensure models dir exists
    os.makedirs(os.path.join(base_dir, "models"), exist_ok=True)
    
    print(f"Reading features from file://{features_path}...")
    df = spark.read.parquet("file://" + features_path)
    
    # Filter out rows where cost or other critical features are null/NaN to prevent GBT training error
    import pyspark.sql.functions as F
    df = df.filter(F.col("cost").isNotNull() & ~F.isnan(F.col("cost")))
    
    # Check max date to perform time-based split
    max_date_row = df.select(spark_max(col("date")).alias("max_date")).first()
    max_date = max_date_row["max_date"]
    print(f"Dataset goes up to: {max_date}")
    
    import datetime
    cutoff_date = max_date - datetime.timedelta(days=28)
    train_start = cutoff_date - datetime.timedelta(days=90)
    print(f"Time-based split cutoff date: {cutoff_date}")
    print(f"Training data restricted to start at: {train_start} to speed up demo")
    
    train_df = df.filter((col("date") >= train_start) & (col("date") < cutoff_date))
    test_df = df.filter(col("date") >= cutoff_date)
    
    print(f"Train size: {train_df.count()} rows")
    print(f"Test size: {test_df.count()} rows")
    
    print("Training GBTRegressor...")
    # Keep maxIter low to save training time for the demo. Set maxBins high enough for item_id (3050 items).
    gbt = GBTRegressor(featuresCol="features", labelCol="target_sales", maxIter=20, maxDepth=5, stepSize=0.1, seed=42, maxBins=4000)
    
    model = gbt.fit(train_df)
    print("Model trained.")
    
    print("Evaluating on test set...")
    predictions = model.transform(test_df)
    
    # RMSE and MAE
    evaluator_rmse = RegressionEvaluator(labelCol="target_sales", predictionCol="prediction", metricName="rmse")
    evaluator_mae = RegressionEvaluator(labelCol="target_sales", predictionCol="prediction", metricName="mae")
    
    rmse = evaluator_rmse.evaluate(predictions)
    mae = evaluator_mae.evaluate(predictions)
    
    # WMAPE
    wmape_df = predictions.select(
        spark_sum(spark_abs(col("target_sales") - col("prediction"))).alias("err_sum"),
        spark_sum(spark_abs(col("target_sales"))).alias("actual_sum")
    ).first()
    
    err_sum = wmape_df["err_sum"]
    actual_sum = wmape_df["actual_sum"]
    wmape = err_sum / actual_sum if actual_sum != 0 else 0.0
    
    print(f"Evaluation Metrics:")
    print(f"  RMSE:  {rmse:.4f}")
    print(f"  MAE:   {mae:.4f}")
    print(f"  WMAPE: {wmape:.4f}")
    
    metrics = {
        "rmse": rmse,
        "mae": mae,
        "wmape": wmape
    }
    with open(os.path.join(base_dir, "models", "metrics.json"), "w") as f:
        json.dump(metrics, f)
        
    print(f"Saving model to {model_save_path}...")
    model.write().overwrite().save("file://" + model_save_path)
    print("Training Phase complete!")
    spark.stop()

if __name__ == "__main__":
    run_training()

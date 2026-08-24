import os
import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, lit, explode, array
from pyspark.sql.types import FloatType, ArrayType
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.ml.regression import GBTRegressionModel
import psycopg2

def modify_features(vec, current_price, candidate_price):
    # sell_price is at index 22
    # price_diff_from_avg is at index 23
    arr = vec.toArray().copy()
    old_price_diff = arr[23]
    
    # Calculate new diff
    new_price_diff = old_price_diff + (candidate_price - current_price)
    
    arr[22] = candidate_price
    arr[23] = new_price_diff
    
    return Vectors.dense(arr)

def run_optimization():
    spark = SparkSession.builder \
        .appName("SmartPrice-Optimizer") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
        
    print("Spark session created for Optimization Loop.")
    
    base_dir = "/home/rajkumar/SmartPrice"
    features_path = os.path.join(base_dir, "data", "processed", "features")
    model_path = os.path.join(base_dir, "models", "gbt_v1")
    
    print("Loading model...")
    model = GBTRegressionModel.load("file://" + model_path)
    
    print("Loading latest features from parquet...")
    df_features = spark.read.parquet("file://" + features_path)
    
    # We only need the latest row per item/store.
    # We can use window function to get row_number == 1 order by date desc, or just groupby max date
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number
    w = Window.partitionBy("item_id", "store_id").orderBy(col("date").desc())
    latest_features = df_features.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")
    
    # We will run this loop continuously every 60s
    while True:
        print("\n--- Starting optimization cycle ---")
        
        # 1. Fetch current stock and price from Postgres
        conn = psycopg2.connect(
            dbname="smartprice",
            user="smartprice",
            password="password",
            host="localhost",
            port="5432"
        )
        cur = conn.cursor()
        
        cur.execute("SELECT item_id, store_id, stock_count FROM current_stock")
        stock_rows = cur.fetchall()
        stock_dict = {(r[0], r[1]): r[2] for r in stock_rows}
        
        cur.execute("SELECT item_id, store_id, sell_price FROM current_price")
        price_rows = cur.fetchall()
        price_dict = {(r[0], r[1]): float(r[2]) for r in price_rows}
        
        if not stock_dict or not price_dict:
            print("No data in Postgres yet. Waiting...")
            cur.close()
            conn.collect()
            time.sleep(10)
            continue
            
        # To make it fast for demo, we'll process locally in pandas/python for the candidates 
        # OR we can do it in PySpark. PySpark batching is better if we have many items.
        # But we need to filter `latest_features` to active items and update with Postgres current_price.
        # Since this is a demo and we have ~30k items, PySpark transform is good.
        
        # Actually, let's just create a spark dataframe from the postgres data
        pg_data = []
        for (item_id, store_id), curr_stock in stock_dict.items():
            curr_price = price_dict.get((item_id, store_id), 1.99)
            pg_data.append((item_id, store_id, curr_stock, curr_price))
            
        pg_df = spark.createDataFrame(pg_data, ["item_id", "store_id", "curr_stock", "curr_price"])
        
        # Join with latest features
        joined_df = latest_features.join(pg_df, ["item_id", "store_id"], "inner")
        
        # Generate candidate prices: 0.85 to 1.15
        multipliers = [0.85, 0.90, 0.95, 1.0, 1.05, 1.10, 1.15]
        
        def generate_candidates(price):
            return [price * m for m in multipliers]
            
        cand_udf = udf(generate_candidates, ArrayType(FloatType()))
        
        df_candidates = joined_df.withColumn("candidate_price", explode(cand_udf(col("curr_price"))))
        
        # Update features vector
        mod_feat_udf = udf(modify_features, VectorUDT())
        df_eval = df_candidates.withColumn("features", mod_feat_udf(col("features"), col("curr_price"), col("candidate_price")))
        
        print("Running model predictions on candidate prices...")
        predictions = model.transform(df_eval)
        
        # Calculate profit = (candidate_price - cost) * prediction
        preds_df = predictions.withColumn("predicted_profit", (col("candidate_price") - col("cost")) * col("prediction"))
        
        # Collect results to driver to pick best price and apply scarcity adjustment
        # We need item_id, store_id, curr_stock, curr_price, candidate_price, prediction, predicted_profit
        results = preds_df.select("item_id", "store_id", "curr_stock", "curr_price", "candidate_price", "prediction", "predicted_profit").collect()
        
        # Group by item_store
        from collections import defaultdict
        grouped = defaultdict(list)
        for r in results:
            grouped[(r['item_id'], r['store_id'])].append({
                "cand": r['candidate_price'],
                "pred": r['prediction'],
                "profit": r['predicted_profit'],
                "stock": r['curr_stock'],
                "curr_price": r['curr_price']
            })
            
        # Decide final price and write to PG
        updates = []
        history_inserts = []
        
        for (item_id, store_id), candidates in grouped.items():
            # Sort by profit descending
            candidates.sort(key=lambda x: x['profit'], reverse=True)
            
            best = candidates[0]
            stock = best['stock']
            pred = best['pred']
            
            # Scarcity adjustment logic
            # If stock is < 3 days of forecasted demand at current best price, bias higher
            # If stock is > 14 days of forecasted demand, bias lower
            final_cand = best
            reason = f"Profit maximizing price. Max profit: {best['profit']:.2f}"
            
            if stock < pred * 3:
                # Pick the highest price candidate that still sells something
                candidates.sort(key=lambda x: x['cand'], reverse=True)
                for c in candidates:
                    if c['pred'] > 0:
                        final_cand = c
                        reason = f"Scarcity pricing: Low stock ({stock}) vs daily demand ({pred:.2f}). Selected higher margin."
                        break
            elif stock > pred * 14:
                # Markdown
                candidates.sort(key=lambda x: x['cand'])
                for c in candidates:
                    if c['pred'] > 0:
                        final_cand = c
                        reason = f"Markdown pricing: High stock ({stock}) vs daily demand ({pred:.2f}). Selected lower price to move volume."
                        break
                        
            updates.append((float(final_cand['cand']), item_id, store_id))
            
            # Reasoning JSON
            reason_json = json.dumps({
                "candidates": [{"price": round(c['cand'], 2), "pred": round(c['pred'], 2), "profit": round(c['profit'], 2)} for c in candidates],
                "logic": reason
            })
            
            history_inserts.append((
                item_id, store_id, float(final_cand['cand']), 
                float(final_cand['pred']), float(final_cand['profit']), reason_json
            ))
            
        print(f"Updating {len(updates)} prices in Postgres...")
        # Batch update prices
        from psycopg2.extras import execute_batch
        
        execute_batch(cur, """
            UPDATE current_price 
            SET sell_price = %s, last_updated = CURRENT_TIMESTAMP
            WHERE item_id = %s AND store_id = %s
        """, updates)
        
        # Batch insert history
        execute_batch(cur, """
            INSERT INTO price_history (item_id, store_id, sell_price, predicted_demand, predicted_profit, reasoning)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, history_inserts)
        
        conn.commit()
        cur.close()
        conn.close()
        
        print("Cycle complete. Sleeping for 60 seconds...")
        time.sleep(60)

if __name__ == "__main__":
    run_optimization()

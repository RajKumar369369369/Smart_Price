import time
import psycopg2

def run_anomaly_detection():
    print("Starting Anomaly Detection Automation...")
    
    # Keep track of last checked log ID to process incrementally
    last_checked_id = 0
    
    while True:
        try:
            conn = psycopg2.connect(
                dbname="smartprice",
                user="smartprice",
                password="password",
                host="localhost",
                port="5432"
            )
            cur = conn.cursor()
            
            # Fetch new sales
            cur.execute("""
                SELECT id, item_id, store_id, qty, purchase_timestamp 
                FROM sales_log
                WHERE id > %s
                ORDER BY id ASC
            """, (last_checked_id,))
            
            sales = cur.fetchall()
            
            if sales:
                # Get latest forecasts
                cur.execute("""
                    SELECT DISTINCT ON (item_id, store_id)
                        item_id, store_id, predicted_demand
                    FROM price_history
                    ORDER BY item_id, store_id, created_at DESC
                """)
                forecasts = {(row[0], row[1]): row[2] for row in cur.fetchall()}
                
                anomalies = []
                max_id = last_checked_id
                
                for row in sales:
                    sale_id, item_id, store_id, actual, ts = row
                    max_id = max(max_id, sale_id)
                    
                    forecast = forecasts.get((item_id, store_id))
                    
                    if forecast is not None:
                        # Since forecast is per day, and this is a single event, comparing directly is a bit crude.
                        # For the sake of the demo, if a single purchase quantity is significantly higher than the daily forecast, 
                        # we flag it as an anomaly (demand spike).
                        residual = actual - forecast
                        
                        # Demo threshold: If actual purchase qty is > forecast + 3
                        # We flag it.
                        if residual > 3:
                            anomalies.append((item_id, store_id, actual, forecast, residual, ts))
                            print(f"Anomaly detected! {item_id} at {store_id}: actual {actual}, forecast {forecast:.2f}")
                            
                if anomalies:
                    from psycopg2.extras import execute_batch
                    execute_batch(cur, """
                        INSERT INTO anomaly_log (item_id, store_id, actual_sales, forecasted_sales, residual, created_at)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, anomalies)
                
                last_checked_id = max_id
                
            conn.commit()
            cur.close()
            conn.close()
            
            # Run frequently to catch anomalies in real time
            time.sleep(5)
            
        except Exception as e:
            print(f"Error in anomaly detection: {e}")
            time.sleep(5)

if __name__ == "__main__":
    run_anomaly_detection()

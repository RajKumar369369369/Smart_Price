import time
import psycopg2

def run_restock_check():
    print("Starting Restock Alerts Automation...")
    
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
            
            # For 7-day forecast, we use the model's t+1 single-step prediction
            # from the most recent price optimization cycle, multiplied by 7.
            # We get the latest predicted_demand from price_history using a subquery
            
            query = """
                WITH latest_forecast AS (
                    SELECT DISTINCT ON (item_id, store_id)
                        item_id, store_id, predicted_demand
                    FROM price_history
                    ORDER BY item_id, store_id, created_at DESC
                )
                SELECT 
                    s.item_id, 
                    s.store_id, 
                    s.stock_count, 
                    COALESCE(f.predicted_demand * 7, 0) as forecast_7day
                FROM current_stock s
                LEFT JOIN latest_forecast f 
                ON s.item_id = f.item_id AND s.store_id = f.store_id
            """
            
            cur.execute(query)
            rows = cur.fetchall()
            
            alerts_inserted = 0
            
            for row in rows:
                item_id, store_id, stock, forecast_7day = row
                
                # If forecasted 7-day demand > current stock
                if forecast_7day > stock:
                    deficit = forecast_7day - stock
                    
                    # Check if pending alert already exists
                    cur.execute("""
                        SELECT id FROM restock_alerts 
                        WHERE item_id = %s AND store_id = %s AND status = 'pending'
                    """, (item_id, store_id))
                    
                    existing = cur.fetchone()
                    
                    if not existing:
                        cur.execute("""
                            INSERT INTO restock_alerts (item_id, store_id, current_stock, forecast_7day, deficit, status)
                            VALUES (%s, %s, %s, %s, %s, 'pending')
                        """, (item_id, store_id, stock, forecast_7day, deficit))
                        alerts_inserted += 1
                        print(f"Alert generated: {item_id} at {store_id}. Stock: {stock}, Forecast: {forecast_7day:.2f}")
            
            conn.commit()
            cur.close()
            conn.close()
            
            print(f"Restock cycle complete. Inserted {alerts_inserted} new alerts. Sleeping for 60s...")
            time.sleep(60)
            
        except Exception as e:
            print(f"Error in restock automation: {e}")
            time.sleep(60)

if __name__ == "__main__":
    run_restock_check()

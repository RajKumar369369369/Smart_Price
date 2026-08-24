import json
import psycopg2
from kafka import KafkaConsumer

def run_consumer():
    print("Starting Lightweight Python Kafka Consumer for Purchases...")
    
    # Connect to Postgres
    conn = psycopg2.connect(
        dbname="smartprice",
        user="smartprice",
        password="password",
        host="localhost",
        port="5432"
    )
    # Enable auto-commit for the streaming consumer
    conn.autocommit = True
    cur = conn.cursor()
    
    consumer = KafkaConsumer(
        'purchases',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='latest',
        api_version=(2, 8, 1),
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    print("Connected to Kafka. Waiting for purchases...")
    
    try:
        for message in consumer:
            data = message.value
            item_id = data.get('item_id')
            store_id = data.get('store_id')
            qty = data.get('qty')
            ts = data.get('timestamp')
            
            # Decrement stock (prevent going below 0 for demo purposes, or let it go negative to show stockout)
            cur.execute("""
                UPDATE current_stock 
                SET stock_count = GREATEST(stock_count - %s, 0), last_updated = CURRENT_TIMESTAMP
                WHERE item_id = %s AND store_id = %s
            """, (qty, item_id, store_id))
            
            # Log the sale
            cur.execute("""
                INSERT INTO sales_log (item_id, store_id, qty, purchase_timestamp)
                VALUES (%s, %s, %s, %s)
            """, (item_id, store_id, qty, ts))
            
            print(f"Processed purchase: {qty}x {item_id} at {store_id}")
            
    except KeyboardInterrupt:
        print("Stopping consumer.")
    finally:
        cur.close()
        conn.close()
        consumer.close()

if __name__ == "__main__":
    run_consumer()

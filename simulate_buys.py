import os
import json
import time
import random
import datetime
from kafka import KafkaProducer

def load_weights(filepath):
    with open(filepath, "r") as f:
        return json.load(f)

def generate_purchase(weights):
    # Select a store (uniform)
    store_id = random.choice(list(weights.keys()))
    
    # Select an item based on weights
    items = list(weights[store_id].keys())
    item_weights = list(weights[store_id].values())
    
    # Random.choices takes weights directly
    item_id = random.choices(items, weights=item_weights, k=1)[0]
    
    # Qty 1-3
    qty = random.choices([1, 2, 3], weights=[0.7, 0.2, 0.1], k=1)[0]
    
    timestamp = datetime.datetime.utcnow().isoformat() + "Z"
    
    return {
        "item_id": item_id,
        "store_id": store_id,
        "qty": qty,
        "timestamp": timestamp
    }

def run_simulation():
    print("Starting Kafka Purchase Simulator...")
    base_dir = "/home/rajkumar/SmartPrice"
    weights_path = os.path.join(base_dir, "data", "processed", "sim_weights.json")
    
    # Wait for weights file to exist
    while not os.path.exists(weights_path):
        print("Waiting for sim_weights.json to be created by setup_db.py...")
        time.sleep(5)
        
    weights = load_weights(weights_path)
    print("Loaded weights for simulation.")
    
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        api_version=(2, 8, 1),
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("Producer connected. Starting purchase simulation loop (Ctrl+C to stop)...")
    
    topic = "purchases"
    
    try:
        while True:
            purchase = generate_purchase(weights)
            producer.send(topic, value=purchase)
            print(f"Emitted: {purchase}")
            
            # Sleep 10-100ms for high volume or 1-2s for slow demo
            # Let's emit 2-3 events per second
            time.sleep(random.uniform(0.1, 0.5))
            
    except KeyboardInterrupt:
        print("Stopping simulator.")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    run_simulation()

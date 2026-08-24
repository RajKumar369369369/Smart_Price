import asyncio
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from sqlalchemy import create_engine, text
from pydantic import BaseModel
from typing import List, Dict

app = FastAPI(title="SmartPrice API")

# Setup DB connection
DATABASE_URL = "postgresql+psycopg2://smartprice:password@localhost:5432/smartprice"
engine = create_engine(DATABASE_URL)

@app.get("/forecast/{item_id}/{store_id}")
def get_forecast(item_id: str, store_id: str):
    with engine.connect() as conn:
        res = conn.execute(
            text("""
                SELECT predicted_demand, predicted_profit, reasoning, created_at
                FROM price_history 
                WHERE item_id = :item AND store_id = :store
                ORDER BY created_at DESC LIMIT 10
            """), {"item": item_id, "store": store_id}
        ).fetchall()
    return [{"predicted_demand": r[0], "predicted_profit": r[1], "reasoning": json.loads(r[2]) if r[2] else None, "timestamp": r[3]} for r in res]

@app.get("/trending")
def get_trending():
    # Items with highest predicted demand
    with engine.connect() as conn:
        res = conn.execute(
            text("""
                SELECT DISTINCT ON (item_id, store_id) 
                    item_id, store_id, predicted_demand
                FROM price_history
                ORDER BY item_id, store_id, created_at DESC
            """)
        ).fetchall()
    
    # Sort by demand desc
    sorted_res = sorted(res, key=lambda x: x[2] if x[2] else 0, reverse=True)[:20]
    return [{"item_id": r[0], "store_id": r[1], "predicted_demand": float(r[2])} for r in sorted_res]

@app.get("/restock-alerts")
def get_restock_alerts():
    with engine.connect() as conn:
        res = conn.execute(
            text("SELECT item_id, store_id, current_stock, forecast_7day, deficit, status FROM restock_alerts WHERE status = 'pending' ORDER BY created_at DESC LIMIT 50")
        ).fetchall()
    return [{"item_id": r[0], "store_id": r[1], "current_stock": r[2], "forecast_7day": r[3], "deficit": r[4], "status": r[5]} for r in res]

@app.get("/price-history/{item_id}/{store_id}")
def get_price_history(item_id: str, store_id: str):
    with engine.connect() as conn:
        res = conn.execute(
            text("""
                SELECT sell_price, predicted_demand, predicted_profit, reasoning, created_at 
                FROM price_history 
                WHERE item_id = :item AND store_id = :store 
                ORDER BY created_at ASC
            """), {"item": item_id, "store": store_id}
        ).fetchall()
    return [{"sell_price": float(r[0]), "predicted_demand": float(r[1]), "predicted_profit": float(r[2]), "reasoning": json.loads(r[3]) if r[3] else None, "timestamp": str(r[4])} for r in res]

@app.get("/anomalies")
def get_anomalies():
    with engine.connect() as conn:
        res = conn.execute(
            text("SELECT item_id, store_id, actual_sales, forecasted_sales, residual, created_at FROM anomaly_log ORDER BY created_at DESC LIMIT 50")
        ).fetchall()
    return [{"item_id": r[0], "store_id": r[1], "actual_sales": r[2], "forecasted_sales": r[3], "residual": r[4], "timestamp": str(r[5])} for r in res]

@app.websocket("/live-updates")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            # Fetch latest overview for dashboard
            with engine.connect() as conn:
                # Top 50 items (limit for demo)
                res = conn.execute(text("""
                    SELECT c.item_id, c.store_id, c.stock_count, p.sell_price
                    FROM current_stock c
                    JOIN current_price p ON c.item_id = p.item_id AND c.store_id = p.store_id
                    LIMIT 50
                """)).fetchall()
                
            data = [{"item_id": r[0], "store_id": r[1], "stock_count": r[2], "sell_price": float(r[3])} for r in res]
            await websocket.send_json({"type": "grid_update", "data": data})
            await asyncio.sleep(2)
            
    except WebSocketDisconnect:
        print("Client disconnected")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)


"""
source venv/bin/activate && python stream_purchases.py
source venv/bin/activate && python simulate_buys.py
source venv/bin/activate && python optimize_price.py
source venv/bin/activate && python restock_alerts.py
source venv/bin/activate && python anomaly_detect.py

source venv/bin/activate && python api.py
source venv/bin/activate && streamlit run dashboard.py
"""
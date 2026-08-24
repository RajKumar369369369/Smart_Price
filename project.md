# SmartPrice — Real-Time Demand Forecasting, Dynamic Pricing & Inventory Automation

**Target environment:** Ubuntu (local machine)
**Dataset:** Kaggle M5 Forecasting dataset (already available in the project)
**Build agent instructions:** This document is a complete build spec. Execute phases in order. Each phase has a clear deliverable and "definition of done." Do not skip environment setup — everything downstream depends on it.

---

## 1. Project Summary

An end-to-end system that:
1. Trains a demand forecasting model (PySpark MLlib GBTRegressor) on the M5 dataset.
2. Simulates real-time purchases via Kafka, depleting live stock per item.
3. Uses the forecasting model to run a **price optimization loop** — testing candidate prices, predicting demand at each, and picking the price that maximizes predicted profit.
4. Runs **restock automation** — flags/triggers reorder when forecasted 7-day demand exceeds current stock.
5. Runs **anomaly detection** on the streaming layer — flags when actual incoming sales deviate significantly from forecast.
6. Displays everything on a live, Amazon-style product dashboard (no cart/checkout — read-only live view).

**Explicit scope boundary:** No user authentication, no cart, no checkout, no personalized "recommended for you" (M5 has no user-level data — do not fabricate this). All simulated/synthetic fields (cost, initial stock) must be clearly labeled as simulated in the README and in code comments.

---

## 2. Environment Setup (Phase 0)

Use Docker Compose for all infra so the whole stack is reproducible.

**Services required:**
- Zookeeper + Kafka (single broker is fine)
- Spark (master + 1 worker, or local mode is acceptable given single-machine scope)
- HDFS (single-node: namenode + datanode) — or substitute local filesystem/Parquet if HDFS setup proves too heavy; note the substitution in README if made
- Postgres (stores: current_stock, current_price, price_history, forecasts, restock_alerts, anomaly_log)
- Redis (optional, only if Postgres write latency becomes a bottleneck for the per-minute price loop — start with Postgres, add Redis only if needed)

**Local Python environment:**
- venv with: `pyspark`, `kafka-python`, `pandas`, `fastapi`, `uvicorn`, `psycopg2-binary`, `sqlalchemy`, `streamlit` (or a lightweight React app if agent prefers — see Phase 7)

**Deliverable:** `docker-compose.yml` bringing up all services with one command; `requirements.txt`; a `Makefile` or `setup.sh` that initializes HDFS directories and Postgres schema.

**Definition of done:** `docker compose up` succeeds, Kafka topic can be created and a test message produced/consumed, Spark can read/write to HDFS (or local Parquet fallback), Postgres accepts connections from Python.

---

## 3. Data Ingestion (Phase 1)

- Load `sales_train_evaluation.csv` (or `validation`), `calendar.csv`, `sell_prices.csv` from the local M5 dataset copy into HDFS raw zone (`/raw/m5/...`).
- Verify row counts match expected (~68M+ after unpivot).

**Definition of done:** All three raw files land in HDFS/raw zone, readable via Spark.

---

## 4. ETL / Transformation (Phase 2)

- Unpivot wide-format `sales_train` (`d_1`...`d_1913` columns) into long format: `(item_id, store_id, dept_id, cat_id, state_id, date, sales)` using PySpark `stack()`.
- Join with `calendar.csv` on date → adds `wm_yr_wk`, `event_name_1`, `event_type_1`, `snap_CA`, `snap_TX`, `snap_WI`, `weekday`, `month`, `year`.
- Join with `sell_prices.csv` on `item_id, store_id, wm_yr_wk` → adds `sell_price`.
- Clean nulls, cast types, write to HDFS as partitioned Parquet (`partition by store_id, year`).
- **Add simulated `cost` field:** `cost = sell_price * uniform_random(0.55, 0.75)`, fixed per item_id (generate once, store in a lookup table). Clearly comment this as simulated margin data.

**Definition of done:** A single long-format Parquet table exists in HDFS with all joined columns + simulated cost, queryable via Spark SQL.

---

## 5. Feature Engineering (Phase 3)

Build the feature pipeline (Spark window functions + `VectorAssembler`). Full feature list:

**Identifiers (categorical, encoded via StringIndexer):**
- `item_id`, `store_id`, `dept_id`, `cat_id`, `state_id`

**Lag features:**
- `lag_7`, `lag_14`, `lag_28`
- `rolling_avg_7`, `rolling_avg_14`
- `rolling_std_7`, `rolling_std_14`

**Calendar features:**
- `day_of_week`, `month`, `year`, `week_of_year`, `is_weekend`
- `event_name_1`, `event_type_1` (encoded)
- `snap_CA`, `snap_TX`, `snap_WI`

**Price features:**
- `sell_price`
- `price_diff_from_avg` (current price vs. trailing 28-day average price for that item — captures promo/markdown effect)

**Sparsity/lifecycle features:**
- `days_since_release`
- `zero_sales_ratio_last_28d`

**Target:**
- `sales` at forecast horizon t+1 (single-step). **Use single-step (t+1) forecasting as the core model** — simpler, and sufficient for the price-optimization loop, which re-runs every cycle anyway. Note in README that multi-step (7-day sum) was considered but single-step-refreshed-frequently was chosen for the live-pricing use case.

**Definition of done:** A feature-engineered, assembled feature vector table ready for training, saved to HDFS/Parquet.

---

## 6. Model Training (Phase 4)

- **Time-based train/test split** (not random) — e.g. train on all data before a cutoff date, test on the final N days. Random splitting leaks future information into training for time-series data; this must be time-based.
- Train `GBTRegressor` (PySpark MLlib) on the assembled features.
- Tune `maxDepth`, `maxIter`, `stepSize` via `CrossValidator` with a time-series-aware split, or manual grid search if CrossValidator's default k-fold proves inappropriate for time series (flag this tradeoff in README).
- Evaluate with **RMSE, MAE, and WMAPE** (WMAPE is the standard metric used in the actual M5 competition — include it for comparability).
- Save the trained pipeline (feature pipeline + model) to disk/HDFS, versioned (e.g. `models/gbt_v1/`).

**Definition of done:** Trained model artifact saved and reloadable; evaluation metrics (RMSE/MAE/WMAPE) logged to a file or printed in a training report.

---

## 7. Kafka Purchase Simulation (Phase 5)

Build a Kafka producer script (`simulate_buys.py`) that:
- Randomly selects items/stores and emits simulated "purchase" events (`item_id, store_id, qty, timestamp`) onto a `purchases` topic, at a configurable rate (e.g. every few seconds, adjustable for demo speed).
- Purchase probability per item should be weighted by that item's historical average demand (pull from the training data) so the simulation looks realistic, not uniform-random.

A Spark Structured Streaming (or lightweight Python Kafka consumer) job:
- Consumes `purchases` topic.
- Applies **event-time watermarking** (as in the original project) to handle out-of-order events.
- Decrements `current_stock` in Postgres per item/store on each purchase event.
- Writes each purchase to `price_history`/`sales_log` for later use as "actual" values (needed for anomaly detection in Phase 9).

**Initial stock:** simulate a starting `current_stock` per item/store (e.g. random 50–500 units), clearly labeled as simulated, seeded into Postgres at setup.

**Definition of done:** Running the producer visibly decrements stock counts in Postgres in real time; consumer correctly applies watermarking and doesn't double-count out-of-order events.

---

## 8. Price Optimization Loop (Phase 6)

A scheduled job (runs every N seconds/minutes — configurable, e.g. every 60s for demo purposes) that, for each active item/store:

1. Pull current feature state (latest lags, calendar features, current `sell_price`, current `current_stock`).
2. Generate candidate prices: current price × [0.85, 0.90, 0.95, 1.0, 1.05, 1.10, 1.15] (±15% bounded range — **do not extrapolate beyond this range**, since the model has not seen prices outside its historical training distribution).
3. For each candidate price, run the trained model to get `predicted_units_sold_at_price` (substitute the candidate price into the `sell_price` / `price_diff_from_avg` features, hold everything else constant).
4. Compute `predicted_profit = (candidate_price - cost) * predicted_units_sold_at_price` for each candidate.
5. **Apply a scarcity/stock adjustment:** if `current_stock` is critically low (e.g. below a threshold relative to forecasted demand), bias selection toward higher-price candidates even if not the pure profit-max pick (scarcity pricing). If stock is high relative to forecast, bias toward lower-price candidates (markdown to move inventory). Document this as a rule-based adjustment layered on top of the model's prediction, not something the model itself learned.
6. Select final price, write to `current_price` in Postgres, log to `price_history` with timestamp and the reasoning (predicted demand + profit at chosen price vs. alternatives — this "why this price" data is needed for the UI drill-down).
7. Publish the price update to a Kafka `price_updates` topic (or directly push via websocket to the dashboard — agent's choice, document which).

**Definition of done:** Prices visibly change over time in Postgres/UI in response to simulated stock depletion and demand forecasts; each price change has a logged justification (candidate prices + predicted profit for each).

---

## 9. Restock Automation (Phase 7)

A scheduled job (can run in the same cycle as Phase 8, or its own cadence):

1. For each item/store, compute `forecast_7day` (sum or repeated single-step rollout of the t+1 model over the next 7 days — document which approach is used).
2. Compare `forecast_7day` against `current_stock`.
3. If `forecast_7day > current_stock`, write a row to `restock_alerts` table (item_id, store_id, current_stock, forecast_7day, deficit, timestamp, status='pending').
4. Expose these as "auto-reorder" events in the UI — this does not need to trigger any real external action, just simulate the business logic ("Amazon's inventory planning forecast → PO system" pattern), and clearly log it as such.

**Definition of done:** Restock alerts appear in Postgres/UI whenever simulated stock depletion pushes an item below its forecasted 7-day demand; alert list is queryable via API.

---

## 10. Anomaly Detection on Streaming Layer (Phase 8)

Using the `sales_log` from Phase 7 (actual simulated purchases) vs. the model's forecast for that same item/period:
- Compute `residual = actual - forecast`.
- If `|residual| > threshold` (e.g. 2–3x the historical rolling std for that item), write to an `anomaly_log` table (item_id, store_id, actual, forecast, residual, timestamp).
- Surface these on the dashboard as "⚠️ Unexpected demand spike/drop" badges.

**Definition of done:** Injecting an artificial demand spike into the Kafka purchase simulator (e.g. temporarily boost purchase rate for one item) visibly produces an anomaly log entry and a UI badge.

---

## 11. Serving Layer — API (Phase 9)

FastAPI service exposing:
- `GET /forecast/{item_id}/{store_id}` — current forecast + recent history
- `GET /trending` — items ranked by forecast delta (rising fastest vs. trailing average)
- `GET /restock-alerts` — current pending restock alerts
- `GET /price-history/{item_id}/{store_id}` — price change log with reasoning
- `GET /anomalies` — recent anomaly log entries
- `WS /live-updates` — websocket pushing price/stock/anomaly updates to the dashboard in real time (avoids polling)

**Definition of done:** All endpoints return correct data from Postgres; websocket pushes update events as they're written.

---

## 12. Dashboard UI (Phase 10)

**Scope: a live product-grid dashboard, not a full e-commerce clone.** No auth, no cart, no checkout — this is intentional, keep it out of scope.

- **Main view:** grid of product cards — image (can use placeholder/category icon), name, current price (live-updating), stock count, "🔥 X sold in last hour," trending badge if applicable.
- **Item detail view (on click):** forecast chart (predicted vs. actual over time), price history sparkline, "why this price" panel showing the candidate prices considered and their predicted profit (from Phase 8's logged reasoning), restock alert status if any.
- **Alerts panel:** live feed of restock alerts and anomaly detections.
- **Tech choice:** Streamlit is fastest to build and sufficient for a portfolio demo; use a lightweight React+FastAPI frontend only if the agent judges it can be done without significantly extending timeline. Document which was chosen and why.

**Definition of done:** Dashboard runs locally, updates live as the Kafka simulation runs, all panels above are functional.

---

## 13. Documentation (Phase 11)

Write a `README.md` covering:
- Architecture diagram (ASCII or image) matching Section 1–12 flow.
- How to run: `docker compose up`, setup script, training command, simulation start command, dashboard start command.
- Model metrics achieved (RMSE/MAE/WMAPE).
- **Explicit "Simulated Data" section** listing every synthetic field: `cost` (55–75% of sell_price, randomly assigned per item), `current_stock` (randomized starting inventory), Kafka purchase events (simulated, weighted by historical demand), and noting M5 has no user-level data so no personalized recommendations were built.
- **"Applications" section** listing the real-world use cases this project demonstrates: dynamic pricing/price optimization, inventory replenishment automation, demand-driven markdown, anomaly/stockout detection — with a one-line explanation of each tied to actual industry practice (retail revenue management, supply chain planning).
- Known limitations: price candidates bounded to ±15% to avoid model extrapolation beyond training distribution; single-step (t+1) forecasting refreshed each cycle rather than direct multi-step forecasting.

---

## Build Order Summary (for the agent)

0. Docker Compose + environment setup
1. Data ingestion → HDFS
2. ETL / unpivot / joins / simulated cost field
3. Feature engineering pipeline
4. Model training (time-based split) + evaluation
5. Kafka purchase simulator + stock depletion consumer (with watermarking)
6. Price optimization loop (candidate pricing + profit maximization + scarcity adjustment)
7. Restock automation (forecast vs. stock comparison + alert table)
8. Anomaly detection (actual vs. forecast residuals)
9. FastAPI serving layer (REST + websocket)
10. Dashboard UI (Streamlit or React)
11. README + documentation

Each phase should be committed/checkpointed separately so the project is inspectable and demoable at each stage, not just at the end.
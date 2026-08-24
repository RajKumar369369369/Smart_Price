import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
import plotly.express as px
import json

st.set_page_config(page_title="SmartPrice Dashboard", layout="wide")

@st.cache_resource
def get_engine():
    return create_engine("postgresql+psycopg2://smartprice:password@localhost:5432/smartprice")

engine = get_engine()

def get_grid_data():
    query = """
        SELECT c.item_id, c.store_id, c.stock_count, p.sell_price
        FROM current_stock c
        JOIN current_price p ON c.item_id = p.item_id AND c.store_id = p.store_id
        ORDER BY c.item_id, c.store_id
        LIMIT 24
    """
    return pd.read_sql(query, engine)

def get_alerts():
    return pd.read_sql("SELECT * FROM restock_alerts WHERE status = 'pending' ORDER BY created_at DESC LIMIT 5", engine)

def get_anomalies():
    return pd.read_sql("SELECT * FROM anomaly_log ORDER BY created_at DESC LIMIT 5", engine)

def get_price_history(item_id, store_id):
    query = f"""
        SELECT sell_price, predicted_demand, predicted_profit, reasoning, created_at
        FROM price_history
        WHERE item_id = '{item_id}' AND store_id = '{store_id}'
        ORDER BY created_at ASC
    """
    return pd.read_sql(query, engine)

st.title("SmartPrice Live Dashboard")

# Top Layout: Grid on left, Alerts on right
col_main, col_alerts = st.columns([3, 1])

with col_alerts:
    st.subheader("⚠️ Restock Alerts")
    alerts_df = get_alerts()
    if not alerts_df.empty:
        for _, row in alerts_df.iterrows():
            st.error(f"**{row['item_id']}** at **{row['store_id']}**\n\nStock: {row['current_stock']} | 7d Forecast: {row['forecast_7day']:.0f}")
    else:
        st.success("No pending alerts.")
        
    st.subheader("🚨 Anomalies")
    anom_df = get_anomalies()
    if not anom_df.empty:
        for _, row in anom_df.iterrows():
            st.warning(f"**{row['item_id']}** at **{row['store_id']}**\n\nActual: {row['actual_sales']} vs Forecast: {row['forecasted_sales']:.1f}")
    else:
        st.success("No anomalies detected.")

with col_main:
    st.subheader("Product Grid")
    
    grid_df = get_grid_data()
    
    if grid_df.empty:
        st.info("No products found. Start the simulation and price optimizer.")
    else:
        # Create a 4-column grid
        cols = st.columns(4)
        for idx, row in grid_df.iterrows():
            c = cols[idx % 4]
            with c:
                st.markdown(f"### {row['item_id']}")
                st.markdown(f"**Store:** {row['store_id']}")
                st.markdown(f"**Price:** ${row['sell_price']:.2f}")
                st.markdown(f"**Stock:** {row['stock_count']}")
                
                if st.button("Details", key=f"btn_{row['item_id']}_{row['store_id']}"):
                    st.session_state['selected_item'] = row['item_id']
                    st.session_state['selected_store'] = row['store_id']

st.markdown("---")

if 'selected_item' in st.session_state:
    item = st.session_state['selected_item']
    store = st.session_state['selected_store']
    
    st.header(f"Item Details: {item} at {store}")
    
    history_df = get_price_history(item, store)
    
    if not history_df.empty:
        # Plot price over time
        fig1 = px.line(history_df, x="created_at", y="sell_price", title="Price History", markers=True)
        st.plotly_chart(fig1, use_container_width=True)
        
        # Display reasoning for latest price
        latest = history_df.iloc[-1]
        st.subheader("Why this price?")
        try:
            reason_dict = json.loads(latest['reasoning'])
            st.info(reason_dict.get('logic', 'No logic available'))
            
            cands = pd.DataFrame(reason_dict.get('candidates', []))
            if not cands.empty:
                st.dataframe(cands.style.highlight_max(subset=['profit'], color='lightgreen'))
        except:
            st.write(latest['reasoning'])
    else:
        st.info("No price history available yet. Ensure the 'optimize_price.py' script is actively running in a terminal.")
            
if st.button("Refresh Dashboard"):
    st.experimental_rerun()

"""
RideGuard AI — Executive Dashboard (Streamlit)
Real-time Surge Heatmap  |  Revenue Saved  |  Fraud Monitor
"""

import os
import time
import psycopg2
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go

# ── Page config ───────────────────────────────────────────────────────────
st.set_page_config(
    page_title="RideGuard AI",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── DB connection ─────────────────────────────────────────────────────────
@st.cache_resource
def get_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        user=os.getenv("PG_USER", "rideguard"),
        password=os.getenv("PG_PASSWORD", "rideguard123"),
        dbname=os.getenv("PG_DB", "rideguard_db"),
    )

def query(sql: str) -> pd.DataFrame:
    conn = get_conn()
    conn.autocommit = True
    return pd.read_sql(sql, conn)

# ── Zone coordinates for map ──────────────────────────────────────────────
ZONE_COORDS = {
    "Koregaon_Park":  (18.5362, 73.8942),
    "Hinjewadi":      (18.5912, 73.7389),
    "Shivajinagar":   (18.5308, 73.8475),
    "Hadapsar":       (18.5018, 73.9260),
    "Kothrud":        (18.5074, 73.8077),
}

# ── Header ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
  .header { background: linear-gradient(135deg,#0d1b2a,#1b3a5c);
            padding:1.5rem 2rem; border-radius:12px; margin-bottom:1.5rem; }
  .header h1 { color:#fff; margin:0; font-size:2rem; }
  .header p  { color:#90cdf4; margin:0; }
  .metric-card { background:#0d1b2a; border:1px solid #1e3a5f;
                 border-radius:10px; padding:1rem; text-align:center; }
</style>
<div class="header">
  <h1>🛡️ RideGuard AI — Command Center</h1>
  <p>Real-Time Fraud Detection &amp; Self-Healing Surge Engine | Pune, Maharashtra</p>
</div>
""", unsafe_allow_html=True)

# ── Sidebar ───────────────────────────────────────────────────────────────
st.sidebar.title("⚙️ Controls")
refresh = st.sidebar.slider("Auto-refresh (sec)", 5, 60, 10)
st.sidebar.markdown("---")
st.sidebar.info("Data flows: Kafka → PySpark → PostgreSQL → This Dashboard")

# ── KPI row ───────────────────────────────────────────────────────────────
try:
    total_clean = query("SELECT COUNT(*) AS n FROM bronze.ride_events").iloc[0]["n"]
    total_blocked = query("SELECT COUNT(*) AS n FROM bronze.dead_letter_queue").iloc[0]["n"]
    revenue_saved = total_blocked * 50
    fraud_rate = round(total_blocked / max(total_clean + total_blocked, 1) * 100, 1)
except Exception:
    total_clean = total_blocked = revenue_saved = fraud_rate = 0

k1, k2, k3, k4 = st.columns(4)
k1.metric("✅ Clean Rides", f"{total_clean:,}", help="Events passed by AI layer")
k2.metric("🚫 Ghost Requests Blocked", f"{total_blocked:,}", help="Sent to Data Hospital")
k3.metric("💰 Revenue Saved (₹)", f"₹{revenue_saved:,}", help="@₹50 per ghost surge prevented")
k4.metric("🤖 Fraud Rate", f"{fraud_rate}%", delta=f"-{fraud_rate}% protected")

st.markdown("---")

# ── Row 1: Surge Heatmap + Fraud Timeline ────────────────────────────────
col1, col2 = st.columns([1.2, 1])

with col1:
    st.subheader("🗺️ Live Surge Heatmap — Pune")
    try:
        surge_df = query("""
            SELECT pickup_zone,
                   AVG(real_demand)        AS avg_demand,
                   MAX(surge_multiplier)   AS peak_surge
            FROM silver.surge_zones
            GROUP BY pickup_zone
        """)
        if not surge_df.empty:
            surge_df["lat"] = surge_df["pickup_zone"].map(lambda z: ZONE_COORDS.get(z, (18.52, 73.86))[0])
            surge_df["lng"] = surge_df["pickup_zone"].map(lambda z: ZONE_COORDS.get(z, (18.52, 73.86))[1])
            surge_df["size"] = surge_df["avg_demand"].clip(lower=5)

            fig_map = px.scatter_mapbox(
                surge_df, lat="lat", lon="lng",
                size="size", color="peak_surge",
                color_continuous_scale="OrRd",
                range_color=[1, 4],
                hover_name="pickup_zone",
                hover_data={"avg_demand": ":.0f", "peak_surge": ":.2f"},
                zoom=11, height=400,
                mapbox_style="carto-darkmatter",
            )
            fig_map.update_layout(margin=dict(l=0, r=0, t=0, b=0),
                                  coloraxis_colorbar_title="Surge ×")
            st.plotly_chart(fig_map, use_container_width=True)
        else:
            st.info("Waiting for surge data … start the producer and engine.")
    except Exception as e:
        st.warning(f"Surge data unavailable: {e}")

with col2:
    st.subheader("🚨 Fraud Events — Last 30 min")
    try:
        fraud_ts = query("""
            SELECT DATE_TRUNC('minute', flagged_at) AS minute,
                   pickup_zone,
                   COUNT(*) AS blocked
            FROM bronze.dead_letter_queue
            WHERE flagged_at > NOW() - INTERVAL '30 minutes'
            GROUP BY 1, 2 ORDER BY 1
        """)
        if not fraud_ts.empty:
            fig_fraud = px.bar(
                fraud_ts, x="minute", y="blocked", color="pickup_zone",
                labels={"blocked": "Blocked Requests", "minute": "Time"},
                height=400,
                color_discrete_sequence=px.colors.qualitative.Bold,
            )
            fig_fraud.update_layout(
                plot_bgcolor="#0d1b2a", paper_bgcolor="#0d1b2a",
                font_color="#e2e8f0", legend_title="Zone",
            )
            st.plotly_chart(fig_fraud, use_container_width=True)
        else:
            st.info("No fraud events recorded yet.")
    except Exception as e:
        st.warning(f"Fraud timeline unavailable: {e}")

# ── Row 2: Revenue Saved + Clean vs Dirty donut ──────────────────────────
col3, col4 = st.columns(2)

with col3:
    st.subheader("💸 Revenue Saved Over Time (₹)")
    try:
        rev_df = query("""
            SELECT DATE_TRUNC('minute', flagged_at) AS minute,
                   COUNT(*) * 50 AS revenue_saved
            FROM bronze.dead_letter_queue
            GROUP BY 1 ORDER BY 1
        """)
        if not rev_df.empty:
            fig_rev = px.area(
                rev_df, x="minute", y="revenue_saved",
                color_discrete_sequence=["#38a169"],
                labels={"revenue_saved": "₹ Saved", "minute": "Time"},
                height=300,
            )
            fig_rev.update_layout(
                plot_bgcolor="#0d1b2a", paper_bgcolor="#0d1b2a",
                font_color="#e2e8f0",
            )
            st.plotly_chart(fig_rev, use_container_width=True)
        else:
            st.info("No revenue data yet.")
    except Exception as e:
        st.warning(str(e))

with col4:
    st.subheader("🧩 Traffic Composition")
    try:
        donut_df = pd.DataFrame({
            "Type":  ["✅ Clean Rides", "🚫 Ghost Requests"],
            "Count": [total_clean, total_blocked],
        })
        fig_donut = px.pie(
            donut_df, names="Type", values="Count", hole=0.55,
            color_discrete_sequence=["#3182ce", "#e53e3e"],
            height=300,
        )
        fig_donut.update_layout(
            plot_bgcolor="#0d1b2a", paper_bgcolor="#0d1b2a",
            font_color="#e2e8f0", showlegend=True,
        )
        st.plotly_chart(fig_donut, use_container_width=True)
    except Exception as e:
        st.warning(str(e))

# ── Row 3: Raw data table ─────────────────────────────────────────────────
st.markdown("---")
with st.expander("🔬 Inspect Recent Blocked Events (Data Hospital)"):
    try:
        dlq = query("""
            SELECT event_id, device_id, pickup_zone, latitude, longitude,
                   is_bot, flagged_at
            FROM bronze.dead_letter_queue
            ORDER BY flagged_at DESC LIMIT 50
        """)
        st.dataframe(dlq, use_container_width=True)
    except Exception as e:
        st.info(f"DLQ empty or unavailable: {e}")

# ── Auto-refresh ──────────────────────────────────────────────────────────
st.caption(f"Auto-refreshing every {refresh}s …")
time.sleep(refresh)
st.rerun()

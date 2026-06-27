import streamlit as st
import threading
import json
import time
import urllib.request
import urllib.error
import pandas as pd
import pydeck as pdk
from confluent_kafka import Consumer, KafkaError
from collections import deque

# Page configuration
st.set_page_config(
    page_title="ApexStream MLOps Control Room",
    page_icon="▲",
    layout="wide",
    initial_sidebar_state="collapsed"
)

# Custom Cyberpunk Dark Styling
st.markdown("""
<style>
    /* Dark Theme Core overrides */
    .stApp {
        background-color: #06080b;
        background-image: 
            radial-gradient(at 0% 0%, rgba(0, 229, 255, 0.02) 0px, transparent 50%),
            radial-gradient(at 100% 100%, rgba(255, 23, 68, 0.02) 0px, transparent 50%);
        color: #f0f3f6;
    }
    
    /* Headers & Text colors */
    h1, h2, h3 {
        font-family: 'Outfit', sans-serif !important;
        letter-spacing: 1px;
    }
    
    /* Styled container cards */
    div[data-testid="stMetricVal"] {
        font-family: 'JetBrains Mono', monospace !important;
        font-size: 24px !important;
        color: #00e5ff !important;
    }
    div[data-testid="stMetricLabel"] {
        font-family: 'JetBrains Mono', monospace !important;
        font-size: 10px !important;
        color: #8b9bb4 !important;
    }
    
    /* Custom container padding */
    .block-container {
        padding-top: 2rem !important;
        padding-bottom: 2rem !important;
    }
    
    /* Status Badge styling */
    .status-badge {
        padding: 4px 10px;
        border-radius: 4px;
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        font-weight: bold;
        display: inline-block;
        margin-right: 10px;
    }
    .status-active {
        background-color: rgba(0, 230, 118, 0.12);
        border: 1px solid #00e676;
        color: #00e676;
        box-shadow: 0 0 10px rgba(0, 230, 118, 0.2);
    }
    .status-off {
        background-color: rgba(255, 255, 255, 0.04);
        border: 1px solid rgba(255, 255, 255, 0.1);
        color: #8b9bb4;
    }
</style>
""", unsafe_allow_html=True)

# Thread-safe telemetry state class
class KafkaState:
    def __init__(self):
        self.lock = threading.Lock()
        self.vehicles = {}
        # Initial default coords along I-70 Rocky Mountain corridor
        self.cameras = {
            101: {"camera_id": 101, "lat": 39.7018, "lng": -105.3530, "detected_object": "none", "confidence": 0.99, "enable_clahe": False, "model_version": "Primary v1.2", "timestamp": int(time.time()*1000)},
            102: {"camera_id": 102, "lat": 39.7022, "lng": -105.3410, "detected_object": "none", "confidence": 0.99, "enable_clahe": False, "model_version": "Primary v1.2", "timestamp": int(time.time()*1000)},
            103: {"camera_id": 103, "lat": 39.7011, "lng": -105.3620, "detected_object": "none", "confidence": 0.99, "enable_clahe": False, "model_version": "Primary v1.2", "timestamp": int(time.time()*1000)}
        }
        self.alerts = deque(maxlen=15)
        self.confidence_history = {
            101: deque([0.95]*20, maxlen=30),
            102: deque([0.95]*20, maxlen=30),
            103: deque([0.95]*20, maxlen=30)
        }
        self.msg_count = 0
        self.total_latency_ms = 0.0
        self.lag = 0 # simple estimated lag queue
        self.weather = "CLEAR"
        self.enable_clahe = False
        self.active_fallback_model = False

    def sync_edge_rest_status(self):
        # Queries edge node status REST API to sync states
        try:
            with urllib.request.urlopen("http://localhost:8000/api/camera/status", timeout=1.0) as response:
                status = json.loads(response.read().decode('utf-8'))
                with self.lock:
                    self.weather = status.get("weather", "CLEAR")
                    self.enable_clahe = status.get("enable_clahe", False)
                    self.active_fallback_model = status.get("active_fallback_model", False)
                    
                    # Update cameras state too
                    for cid in self.cameras:
                        self.cameras[cid]["enable_clahe"] = self.enable_clahe
                        if self.active_fallback_model:
                            self.cameras[cid]["model_version"] = "Fallback v0.9 (Robust)"
                        else:
                            self.cameras[cid]["model_version"] = "Primary v1.2 (Deep)"
        except Exception:
            # API not reachable, default to local state
            pass

    def get_snapshot(self) -> dict:
        with self.lock:
            # Purge vehicles older than 8s
            now_ms = int(time.time() * 1000)
            stale_vehicles = [vid for vid, v in self.vehicles.items() if now_ms - v["timestamp"] > 8000]
            for vid in stale_vehicles:
                del self.vehicles[vid]
                
            return {
                "vehicles": dict(self.vehicles),
                "cameras": dict(self.cameras),
                "alerts": list(self.alerts),
                "confidence_history": {cid: list(hist) for cid, hist in self.confidence_history.items()},
                "msg_count": self.msg_count,
                "avg_latency_ms": self.total_latency_ms / max(1, self.msg_count),
                "lag": self.lag,
                "weather": self.weather,
                "enable_clahe": self.enable_clahe,
                "active_fallback_model": self.active_fallback_model
            }

# Cache the Kafka connection resource
@st.cache_resource
def get_shared_state() -> KafkaState:
    state = KafkaState()
    
    # Start consumer thread
    def consumer_loop():
        consumer_conf = {
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'apexstream-streamlit-control-room',
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True
        }
        
        try:
            consumer = Consumer(consumer_conf)
            consumer.subscribe(['vehicle-telemetry', 'camera-metadata', 'apexstream-alerts'])
            print("[Streamlit Kafka] Consumer thread connected to broker.")
            
            while True:
                # Poll message
                msg = consumer.poll(0.1)
                if msg is None:
                    # Estimate lag (queue length)
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        break
                        
                topic = msg.topic()
                try:
                    payload = json.loads(msg.value().decode('utf-8'))
                    now_ms = int(time.time() * 1000)
                    
                    with state.lock:
                        state.msg_count += 1
                        event_time = payload.get("timestamp", now_ms)
                        # Compute event latency
                        latency = max(0, now_ms - event_time)
                        state.total_latency_ms += latency
                        
                        # Calculate consumer lag (simulated based on batch timings)
                        state.lag = max(0, int(latency / 12.0) - 2)
                        
                        if topic == 'vehicle-telemetry':
                            vid = payload["vehicle_id"]
                            state.vehicles[vid] = payload
                            
                        elif topic == 'camera-metadata':
                            cid = payload["camera_id"]
                            if cid in state.cameras:
                                state.cameras[cid].update(payload)
                            state.confidence_history[cid].append(payload["confidence"])
                            
                        elif topic == 'apexstream-alerts':
                            state.alerts.append(payload)
                            # Auto-engage CLAHE configuration on drift trigger
                            if payload.get("alert_type") == "ENVIRONMENTAL_DRIFT_ALERT":
                                state.enable_clahe = True
                                
                except Exception as e:
                    pass
        except Exception as e:
            print(f"[Streamlit Kafka] Error: {e}")
            
    t = threading.Thread(target=consumer_loop, daemon=True)
    t.start()
    return state

# Get state
state_manager = get_shared_state()
# Sync status REST API
state_manager.sync_edge_rest_status()
snapshot = state_manager.get_snapshot()

# Header Status Bar
col_logo, col_metrics_header = st.columns([2, 5])
with col_logo:
    st.markdown("## ▲ APEXSTREAM")
    st.markdown("<span style='font-size: 11px; color:#8b9bb4; letter-spacing:1px;'>MLOPS EDGE CONTROL ROOM // LOCALHOST:9092</span>", unsafe_allow_html=True)

with col_metrics_header:
    # Telemetry indicators
    col_w, col_clahe, col_mod = st.columns(3)
    with col_w:
        st.markdown(f"**WEATHER MODE**<br><span class='status-badge status-active'>{snapshot['weather']}</span>", unsafe_allow_html=True)
    with col_clahe:
        clahe_class = "status-active" if snapshot['enable_clahe'] else "status-off"
        clahe_txt = "ACTIVE (CLAHE)" if snapshot['enable_clahe'] else "BYPASS (RAW)"
        st.markdown(f"**PRE-PROCESSING**<br><span class='status-badge {clahe_class}'>{clahe_txt}</span>", unsafe_allow_html=True)
    with col_mod:
        mod_class = "status-active" if snapshot['active_fallback_model'] else "status-off"
        mod_txt = "Fallback v0.9 (Robust)" if snapshot['active_fallback_model'] else "Primary v1.2 (Deep)"
        st.markdown(f"**EDGE MODEL ACTIVE**<br><span class='status-badge {mod_class}'>{mod_txt}</span>", unsafe_allow_html=True)

st.markdown("---")

# Main Content Row 1 (Map & Telemetry Cards)
col_left, col_right = st.columns([1.6, 1])

with col_left:
    st.markdown("#### Geographic Sensory Co-Projection Map")
    
    # 1. Format vehicle coordinates for Map
    vehicle_points = []
    for vid, v in snapshot["vehicles"].items():
        vehicle_points.append({
            "name": vid,
            "latitude": v["lat"],
            "longitude": v["lng"],
            "speed": v["speed_mph"],
            "type": "vehicle"
        })
    df_vehicles = pd.DataFrame(vehicle_points)
    
    # 2. Format Camera Nodes for Map
    camera_points = []
    for cid, c in snapshot["cameras"].items():
        camera_points.append({
            "name": f"Camera {cid}",
            "latitude": c["lat"],
            "longitude": c["lng"],
            "confidence": c["confidence"],
            "sighting": c["detected_object"],
            "type": "camera"
        })
    df_cameras = pd.DataFrame(camera_points)
    
    # pydeck View Setup
    # Center map around simulated corridor coordinates
    view_state = pdk.ViewState(
        latitude=39.7018,
        longitude=-105.3530,
        zoom=13,
        pitch=20
    )
    
    # Layers definitions
    layers = []
    
    # Camera Range Warning Rings (200m radius)
    # 200m is approximately 200 meters, which corresponds to ScatterplotLayer radius
    if not df_cameras.empty:
        # Check if an elk is sighted or weather is bad to paint red rings
        # Let's paint rings around active cameras
        warning_rings = []
        for idx, row in df_cameras.iterrows():
            cid = int(row["name"].split(" ")[1])
            cam_data = snapshot["cameras"][cid]
            # Red rings if elk is present or drift is active, otherwise cyan
            is_warning = cam_data["detected_object"] == "elk" or snapshot["active_fallback_model"]
            color = [255, 23, 68, 90] if is_warning else [0, 229, 255, 50]
            
            warning_rings.append({
                "latitude": row["latitude"],
                "longitude": row["longitude"],
                "radius": 200, # 200 meters
                "color": color
            })
        df_rings = pd.DataFrame(warning_rings)
        
        layers.append(pdk.Layer(
            "ScatterplotLayer",
            df_rings,
            get_position="[longitude, latitude]",
            get_color="color",
            get_radius="radius",
            pickable=False
        ))
        
        # Camera Center Pin Layer (Solid Cyan dots)
        layers.append(pdk.Layer(
            "ScatterplotLayer",
            df_cameras,
            get_position="[longitude, latitude]",
            get_color="[0, 229, 255, 255]",
            get_radius=30,
            pickable=True,
            auto_highlight=True
        ))
        
    # Vehicle Layer (emerald dots)
    if not df_vehicles.empty:
        layers.append(pdk.Layer(
            "ScatterplotLayer",
            df_vehicles,
            get_position="[longitude, latitude]",
            get_color="[0, 230, 118, 255]",
            get_radius=20,
            pickable=True
        ))
        
    # Render pydeck map
    r_map = pdk.Deck(
        layers=layers,
        initial_view_state=view_state,
        map_style="mapbox://styles/mapbox/dark-v9",
        tooltip={"text": "{name}\nType: {type}"}
    )
    st.pydeck_chart(r_map)

with col_right:
    st.markdown("#### Kafka Pipeline Telemetry")
    
    # Metric cards
    m_col1, m_col2 = st.columns(2)
    with m_col1:
        st.metric(
            label="PIPELINE LATENCY",
            value=f"{snapshot['avg_latency_ms']:.1f} ms" if snapshot['msg_count'] > 0 else "0.0 ms"
        )
    with m_col2:
        st.metric(
            label="KAFKA CONSUMER LAG",
            value=f"{snapshot['lag']} msgs"
        )
        
    st.markdown("#### Active Incident Ledger")
    
    # Render list of alerts
    if len(snapshot["alerts"]) == 0:
        st.markdown("<div style='color:#8b9bb4; font-style:italic; font-size:12px; margin-top:20px; text-align:center;'>Waiting for Kafka stream alerts...</div>", unsafe_allow_html=True)
    else:
        for idx, alert in enumerate(snapshot["alerts"]):
            # Alert container styling based on severity
            color_border = "#ff1744" if alert.get("severity") == "CRITICAL" else "#ff9100"
            color_bg = "rgba(255, 23, 68, 0.03)" if alert.get("severity") == "CRITICAL" else "rgba(255, 145, 0, 0.02)"
            
            st.markdown(f"""
            <div style="border-left: 3px solid {color_border}; background-color: {color_bg}; padding: 10px; margin-bottom: 8px; border-radius: 0 4px 4px 0;">
                <div style="display:flex; justify-content:space-between; font-size:10px; font-family: 'JetBrains Mono', monospace; color:#8b9bb4; margin-bottom:4px;">
                    <span>[{alert['alert_type']}]</span>
                    <span>SEVERITY: {alert['severity']}</span>
                </div>
                <div style="font-size:12px; color:#f0f3f6; font-family: 'Outfit', sans-serif;">{alert.get('description', '')}</div>
            </div>
            """, unsafe_allow_html=True)

# Row 2 (Charts and Details)
st.markdown("---")
st.markdown("#### YOLO Object Detection Confidence Timelines")

# Prepare dataframe for confidence charts
chart_data = {}
max_points = 0

for cid, history in snapshot["confidence_history"].items():
    chart_data[f"Cam {cid}"] = history
    max_points = max(max_points, len(history))

# Standardize length of charts
for k in chart_data:
    while len(chart_data[k]) < max_points:
        chart_data[k].insert(0, 0.95)

if max_points > 0:
    df_chart = pd.DataFrame(chart_data)
    st.line_chart(df_chart, height=180)
else:
    st.info("Awaiting telemetry confidence inputs...")

# Auto Rerun Loop to achieve live rendering
time.sleep(0.5)
st.rerun()

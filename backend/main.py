import os
import asyncio
import json
import logging
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from typing import Set
from pydantic import BaseModel

from backend.simulator import SensorFusionSimulator
from backend.pipeline import SpatialTemporalJoiner, EdgeDriftDetector, FallbackController

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ApexStream")

app = FastAPI(title="ApexStream Edge Fusion & Drift Pipeline")

# Global instances
simulator = SensorFusionSimulator()
joiner = SpatialTemporalJoiner(temporal_threshold_ms=100.0, spatial_distance_threshold_m=6.0)
drift_detector = EdgeDriftDetector(window_size=50)
fallback_controller = FallbackController()

# Set of active WebSocket connections
active_connections: Set[WebSocket] = set()

# List of historic MLOps alerts to display in the UI log
alerts_log = []

# Serve frontend static assets (html, css, js)
frontend_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "frontend")
if os.path.exists(frontend_dir):
    app.mount("/static", StaticFiles(directory=frontend_dir), name="static")

@app.get("/")
async def get_index():
    index_path = os.path.join(frontend_dir, "index.html")
    if os.path.exists(index_path):
        with open(index_path, "r", encoding="utf-8") as f:
            return HTMLResponse(f.read())
    return HTMLResponse("Frontend files not found. Please create the frontend directory.")

class CameraConfig(BaseModel):
    camera_id: int
    enable_clahe: bool

@app.post("/api/camera/config")
async def update_camera_config(config: CameraConfig):
    simulator.enable_clahe = config.enable_clahe
    logger.info(f"MLOps Config Update: Cam {config.camera_id} CLAHE = {config.enable_clahe}")
    return {"status": "success", "camera_id": config.camera_id, "enable_clahe": simulator.enable_clahe}

@app.get("/api/camera/status")
async def get_camera_status():
    return {
        "enable_clahe": simulator.enable_clahe,
        "active_fallback_model": simulator.active_fallback_model,
        "weather": simulator.weather
    }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections.add(websocket)
    logger.info(f"WebSocket client connected. Total clients: {len(active_connections)}")
    
    # Send baseline data on connection
    await websocket.send_json({
        "type": "init",
        "baseline_confidences": drift_detector.baseline,
        "alerts_history": alerts_log
    })
    
    try:
        while True:
            # Listen for user control messages
            data = await websocket.receive_text()
            message = json.loads(data)
            
            action = message.get("action")
            value = message.get("value")
            
            if action == "set_weather":
                simulator.set_weather(value)
                if value == "CLEAR":
                    simulator.enable_clahe = False
                    drift_detector.reset_rolling_window()
            elif action == "spawn_animal":
                simulator.spawn_animal_crossing(value or "deer")
            elif action == "spawn_vehicle":
                simulator.spawn_vehicle()
            elif action == "reset_drift":
                drift_detector.reset_rolling_window()
                drift_detector.recent_radar_count.clear()
                drift_detector.recent_joined_count.clear()
                logger.info("Drift detector state reset by client request.")
                
    except WebSocketDisconnect:
        active_connections.remove(websocket)
        logger.info(f"WebSocket client disconnected. Total clients: {len(active_connections)}")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        if websocket in active_connections:
            active_connections.remove(websocket)

# Background processing loop
async def pipeline_loop():
    logger.info("Starting ApexStream Edge pipeline loop...")
    while True:
        try:
            # 1. Run simulator step (10 Hz frequency, ~100ms dt)
            sim_frame = simulator.step()
            
            camera_dets = sim_frame["camera_detections"]
            radar_dets = sim_frame["radar_detections"]
            weather = sim_frame["weather"]
            
            # Extract confidence scores for drift detection
            # Only extract scores from genuine camera detections (skip ghost detections to avoid corrupting KS-test,
            # though in real life MLOps monitors all outputs. For simplicity, we feed all camera confidences)
            conf_scores = [c["confidence"] for c in camera_dets]
            drift_detector.add_confidence_scores(conf_scores)
            
            # 2. Run Spatial-Temporal Join Engine
            fused_objects, unmatched_cam, unmatched_rad = joiner.join(camera_dets, radar_dets)
            
            # Feed fusion metrics into drift detector
            # Radar count represents physical targets within sensor field of view
            # (Filtering clutter to keep metrics realistic)
            true_radar_count = len([r for r in radar_dets if not r.get("is_clutter", False)])
            drift_detector.add_fusion_metrics(true_radar_count, len(fused_objects))
            
            # 3. Detect drift using KS-test and sensor discrepancies
            drift_results = drift_detector.detect_drift()
            
            # 4. Update Fallback Controller State
            fallback_state, alert = fallback_controller.update_state(drift_results, weather)
            
            # Sync fallback state back to simulator
            # If the fallback model is active, it modifies camera simulator's confidence baseline/degradation
            simulator.set_fallback_model(fallback_state == "FALLBACK_MODEL")
            
            # Record alert if dispatched
            if alert:
                alerts_log.append(alert)
                # Keep historical alerts capped
                if len(alerts_log) > 50:
                    alerts_log.pop(0)
                    
            # 5. Build Unified Telemetry Frame
            telemetry_frame = {
                "type": "telemetry",
                "timestamp": sim_frame["timestamp"],
                "weather": weather,
                "camera_detections": camera_dets,
                "radar_detections": radar_dets,
                "fused_objects": fused_objects,
                "unmatched_camera": unmatched_cam,
                "unmatched_radar": unmatched_rad,
                "ground_truth": sim_frame["ground_truth"],
                "drift_metrics": drift_results,
                "fallback_state": fallback_state,
                "new_alert": alert,
                "enable_clahe": sim_frame.get("enable_clahe", False)
            }
            
            # 6. Broadcast telemetry to all connected clients
            if active_connections:
                payload = json.dumps(telemetry_frame)
                await asyncio.gather(
                    *[conn.send_text(payload) for conn in active_connections],
                    return_exceptions=True
                )
                
        except Exception as e:
            logger.error(f"Error in pipeline loop: {e}", exc_info=True)
            
        # Delay for ~100ms (10 FPS)
        await asyncio.sleep(0.1)

# Start background pipeline loop on startup
@app.on_event("startup")
async def startup_event():
    asyncio.create_task(pipeline_loop())

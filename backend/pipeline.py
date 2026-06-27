import time
import math
import numpy as np
from collections import deque
from scipy.stats import ks_2samp
from typing import List, Dict, Any, Tuple

class SpatialTemporalJoiner:
    def __init__(self, temporal_threshold_ms: float = 100.0, spatial_distance_threshold_m: float = 5.5):
        self.temporal_threshold = temporal_threshold_ms / 1000.0 # convert to seconds
        self.spatial_distance_threshold = spatial_distance_threshold_m
        
        # Camera specs for projection
        self.img_w = 640
        self.img_h = 480
        self.camera_fov_rad = math.radians(90.0)

    def camera_bbox_to_road_coords(self, bbox: Dict[str, float]) -> Tuple[float, float]:
        # Center of bounding box
        x_center = (bbox["x_min"] + bbox["x_max"]) / 2.0
        y_center = (bbox["y_min"] + bbox["y_max"]) / 2.0
        
        # Normalize to [-0.5, 0.5] range
        x_norm = x_center / self.img_w
        y_norm = y_center / self.img_h
        
        # Estimate range (y) based on bounding box height placement
        # Standard projection: y_norm = 0.4 + (15.0 / range)
        # So: range = 15.0 / (y_norm - 0.4)
        y_est = 15.0 / max(0.01, y_norm - 0.4)
        
        # Estimate azimuth angle based on horizontal position
        # x_norm = 0.5 + (azimuth / fov)
        # So: azimuth = (x_norm - 0.5) * fov
        azimuth_est = (x_norm - 0.5) * self.camera_fov_rad
        
        # Convert to lateral (x) and longitudinal (y) coordinates
        x_est = y_est * math.tan(azimuth_est)
        
        return x_est, y_est

    def radar_polar_to_road_coords(self, r: float, azimuth_deg: float) -> Tuple[float, float]:
        azimuth_rad = math.radians(azimuth_deg)
        x = r * math.sin(azimuth_rad)
        y = r * math.cos(azimuth_rad)
        return x, y

    def join(self, camera_dets: List[Dict[str, Any]], radar_dets: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        fused_objects = []
        matched_camera_ids = set()
        matched_radar_ids = set()
        
        # 1. Project camera detections to road space
        projected_cam = []
        for c in camera_dets:
            if c.get("is_ghost", False):
                # Ghost detections are purely visual false-positives
                continue
            x_cam, y_cam = self.camera_bbox_to_road_coords(c["bbox"])
            projected_cam.append({
                "det": c,
                "x": x_cam,
                "y": y_cam,
                "t": c["timestamp"]
            })
            
        # 2. Project radar detections to road space
        projected_rad = []
        for r in radar_dets:
            if r.get("is_clutter", False):
                # Radar clutter is random noise
                continue
            x_rad, y_rad = self.radar_polar_to_road_coords(r["range"], r["azimuth"])
            projected_rad.append({
                "det": r,
                "x": x_rad,
                "y": y_rad,
                "t": r["timestamp"]
            })

        # 3. Compute cost matrix (distance & time difference)
        candidates = []
        for i, cam in enumerate(projected_cam):
            for j, rad in enumerate(projected_rad):
                dt = abs(cam["t"] - rad["t"])
                if dt > self.temporal_threshold:
                    continue
                    
                dist = math.sqrt((cam["x"] - rad["x"])**2 + (cam["y"] - rad["y"])**2)
                if dist > self.spatial_distance_threshold:
                    continue
                    
                candidates.append((dist, i, j))
                
        # Sort candidates by spatial distance
        candidates.sort(key=lambda x: x[0])
        
        # 4. Greedy 1-to-1 matching
        for dist, cam_idx, rad_idx in candidates:
            cam_id = projected_cam[cam_idx]["det"]["id"]
            rad_id = projected_rad[rad_idx]["det"]["id"]
            
            if cam_id in matched_camera_ids or rad_id in matched_radar_ids:
                continue
                
            matched_camera_ids.add(cam_id)
            matched_radar_ids.add(rad_id)
            
            cam_obj = projected_cam[cam_idx]["det"]
            rad_obj = projected_rad[rad_idx]["det"]
            
            # Fuse telemetry:
            # - Class from Camera
            # - Precise range, azimuth, velocity from Radar
            # - Coordinates: use Radar coordinates (more precise) but adjust slightly with Camera azimuth
            r_rad = rad_obj["range"]
            az_cam = math.degrees(math.atan2(projected_cam[cam_idx]["x"], projected_cam[cam_idx]["y"]))
            
            # Weighted angle fusion: 80% radar azimuth, 20% camera estimated azimuth
            fused_az = 0.8 * rad_obj["azimuth"] + 0.2 * az_cam
            fused_x, fused_y = self.radar_polar_to_road_coords(r_rad, fused_az)
            
            # Time to Impact (TTI) calculation:
            # If object is moving towards the camera (vy < 0) or crossing the road (vx towards center)
            vy = rad_obj["velocity"] # approximate radial velocity as vy for simple TTI
            
            # Let's compute true velocity components if we had history, 
            # for now, we use radial velocity: if moving closer (radial velocity is negative)
            tti = float("inf")
            if rad_obj["velocity"] < -1.0:
                tti = abs(r_rad / rad_obj["velocity"])
                
            fused_objects.append({
                "id": f"fused_{rad_obj['id'].split('_')[1]}",
                "class": cam_obj["class"],
                "confidence": cam_obj["confidence"],
                "x": float(round(fused_x, 2)),
                "y": float(round(fused_y, 2)),
                "range": float(round(r_rad, 2)),
                "azimuth": float(round(fused_az, 2)),
                "velocity": float(round(rad_obj["velocity"], 2)),
                "tti": float(round(tti, 2)) if tti != float("inf") else -1.0,
                "camera_det_id": cam_id,
                "radar_det_id": rad_id,
                "timestamp": time.time()
            })
            
        # Return fused objects, plus unmatched camera & radar objects for visualization
        unmatched_camera = [c for c in camera_dets if c["id"] not in matched_camera_ids]
        unmatched_radar = [r for r in radar_dets if r["id"] not in matched_radar_ids]
        
        return fused_objects, unmatched_camera, unmatched_radar


class EdgeDriftDetector:
    def __init__(self, window_size: int = 50, confidence_threshold: float = 0.45):
        self.window_size = window_size
        self.confidence_threshold = confidence_threshold
        
        # Pre-calibrated baseline confidence scores under CLEAR conditions (Normal distribution N(0.94, 0.03))
        np.random.seed(42)
        self.baseline = np.clip(np.random.normal(loc=0.94, scale=0.03, size=150), 0.50, 1.0).tolist()
        
        # Rolling window for current camera confidence scores
        self.rolling_confidences = deque(maxlen=window_size)
        
        # Health tracking for sensor discrepancy (agreement ratio)
        self.recent_radar_count = deque(maxlen=30)
        self.recent_joined_count = deque(maxlen=30)
        
        # Current metrics
        self.ks_statistic = 0.0
        self.p_value = 1.0
        self.mean_confidence = 0.94
        self.sensor_agreement = 1.0
        self.drift_detected = False

    def add_confidence_scores(self, scores: List[float]):
        for s in scores:
            self.rolling_confidences.append(s)
            
    def add_fusion_metrics(self, radar_count: int, joined_count: int):
        self.recent_radar_count.append(radar_count)
        self.recent_joined_count.append(joined_count)

    def detect_drift(self) -> Dict[str, Any]:
        # 1. Statistical drift detection via Kolmogorov-Smirnov test
        n_samples = len(self.rolling_confidences)
        
        if n_samples >= 15:
            # Perform two-sample KS test
            stat, p = ks_2samp(self.baseline, list(self.rolling_confidences))
            self.ks_statistic = float(round(stat, 4))
            self.p_value = float(round(p, 4))
            self.mean_confidence = float(round(np.mean(self.rolling_confidences), 3))
        else:
            # Not enough samples yet, default to baseline
            self.ks_statistic = 0.0
            self.p_value = 1.0
            if n_samples > 0:
                self.mean_confidence = float(round(np.mean(self.rolling_confidences), 3))
            else:
                self.mean_confidence = 0.94

        # 2. Sensor Agreement / Discrepancy detection
        # If radar detects objects but camera doesn't join them, it means camera is failing
        total_radar = sum(self.recent_radar_count)
        total_joined = sum(self.recent_joined_count)
        
        if total_radar > 4:
            self.sensor_agreement = float(round(total_joined / total_radar, 3))
        else:
            self.sensor_agreement = 1.0 # default to 1.0 if there is no traffic

        # 3. Decision Boundary
        # Drift is triggered if:
        # - KS D-statistic is high (> 0.32) with a significant p-value (< 0.05) AND mean confidence is dropping
        # - OR Sensor agreement is low (< 0.45) while radar sees targets (silent degradation / occlusion)
        ks_drift = (self.ks_statistic > 0.32) and (self.p_value < 0.05) and (self.mean_confidence < 0.85)
        discrepancy_drift = (self.sensor_agreement < 0.45) and (total_radar > 6)
        
        # Extreme occlusion: no camera detections at all for last 20 frames, while radar is seeing things
        extreme_silence = (n_samples == 0) and (total_radar > 8)
        
        self.drift_detected = ks_drift or discrepancy_drift or extreme_silence
        
        return {
            "drift_detected": self.drift_detected,
            "ks_statistic": self.ks_statistic,
            "p_value": self.p_value,
            "mean_confidence": self.mean_confidence,
            "sensor_agreement": self.sensor_agreement,
            "sample_count": n_samples,
            "drift_type": "K-S Distribution Shift" if ks_drift else ("Sensor Agreement Drop" if discrepancy_drift else ("Camera Occlusion/Silence" if extreme_silence else "None"))
        }

    def reset_rolling_window(self):
        self.rolling_confidences.clear()


class FallbackController:
    def __init__(self):
        self.state = "NORMAL" # NORMAL, FALLBACK_MODEL, ACTIVE_WARNING
        self.fallback_cooldown = 0.0 # timestamp to prevent rapid switching
        self.last_state_change = time.time()
        self.alert_dispatched = False

    def update_state(self, drift_results: Dict[str, Any], weather: str) -> Tuple[str, Dict[str, Any]]:
        drift_detected = drift_results["drift_detected"]
        agreement = drift_results["sensor_agreement"]
        mean_conf = drift_results["mean_confidence"]
        
        old_state = self.state
        now = time.time()
        
        # Fallback state machine logic
        if self.state == "NORMAL":
            if drift_detected:
                self.state = "FALLBACK_MODEL"
                self.last_state_change = now
                self.alert_dispatched = False
                
        elif self.state == "FALLBACK_MODEL":
            # If weather cleared and drift goes away (agreement high, KS statistic low, mean confidence recovers)
            if not drift_detected and agreement > 0.85 and mean_conf > 0.88:
                # Add 5 seconds cooldown to prevent flickering
                if now - self.last_state_change > 5.0:
                    self.state = "NORMAL"
                    self.last_state_change = now
                    self.alert_dispatched = False
            
            # If we are in fallback, but it's still drifting heavily (e.g. DIRTY_LENS completely blocking, or FOG extreme)
            # or if sensor agreement is zero (no camera joins at all)
            elif (agreement < 0.15 and drift_results["drift_type"] in ["Sensor Agreement Drop", "Camera Occlusion/Silence"]) or weather == "DIRTY_LENS":
                if now - self.last_state_change > 2.0:
                    self.state = "ACTIVE_WARNING"
                    self.last_state_change = now
                    
        elif self.state == "ACTIVE_WARNING":
            # Can recover to fallback model if sensor agreement climbs back up or weather improves
            if agreement >= 0.50 and weather != "DIRTY_LENS":
                if now - self.last_state_change > 5.0:
                    self.state = "FALLBACK_MODEL"
                    self.last_state_change = now
                    self.alert_dispatched = False
            elif not drift_detected and weather == "CLEAR":
                if now - self.last_state_change > 5.0:
                    self.state = "NORMAL"
                    self.last_state_change = now
                    self.alert_dispatched = False

        # Generate MLOps alert payload if we just entered an alert/fallback state
        alert_payload = None
        if self.state != old_state:
            self.alert_dispatched = False

        if self.state != "NORMAL" and not self.alert_dispatched:
            self.alert_dispatched = True
            alert_payload = {
                "alert_id": f"ALRT_{int(now)}",
                "timestamp": now,
                "edge_node_id": "EDGE_JETSON_Xavier_042",
                "severity": "HIGH" if self.state == "ACTIVE_WARNING" else "WARNING",
                "trigger_reason": drift_results["drift_type"],
                "metrics": {
                    "ks_statistic": drift_results["ks_statistic"],
                    "sensor_agreement": agreement,
                    "mean_confidence": mean_conf,
                    "injected_weather": weather
                },
                "fallback_action_taken": "Switched to noise-resilient Robust Fallback model weights" if self.state == "FALLBACK_MODEL" else "Activated high-intensity physical sign warning indicators & sensor bypass"
            }

        return self.state, alert_payload

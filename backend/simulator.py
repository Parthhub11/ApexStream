import time
import uuid
import random
import math
from typing import List, Dict, Any

class Entity:
    def __init__(self, entity_type: str, x: float, y: float, vx: float, vy: float):
        self.id = str(uuid.uuid4())[:8]
        self.type = entity_type # 'deer', 'bear', 'coyote', 'vehicle'
        self.x = x  # lateral distance (meters), center is road middle
        self.y = y  # longitudinal distance (meters)
        self.vx = vx
        self.vy = vy
        self.width = 1.8 if entity_type == 'vehicle' else 1.0
        self.length = 4.5 if entity_type == 'vehicle' else 1.5

    def update(self, dt: float):
        self.x += self.vx * dt
        self.y += self.vy * dt

    def get_radar_coords(self) -> Dict[str, float]:
        # Range, bearing (azimuth in degrees), radial velocity
        r = math.sqrt(self.x**2 + self.y**2)
        # Azimuth: 0 is straight ahead (along Y axis), positive is right, negative is left
        azimuth = math.degrees(math.atan2(self.x, self.y))
        
        # Radial velocity: projection of velocity vector onto range vector
        # Range vector is (x, y). Velocity is (vx, vy)
        if r > 0.1:
            v_radial = (self.x * self.vx + self.y * self.vy) / r
        else:
            v_radial = 0.0
            
        return {
            "range": r,
            "azimuth": azimuth,
            "velocity": v_radial
        }

    def get_camera_bbox(self, img_w: int = 640, img_h: int = 480) -> Dict[str, float]:
        # Project 3D coordinate (x, y) to 2D image plane
        # Camera is at (0, 0, height=2.0 meters)
        # Simple projection:
        # X_pixel represents horizontal angle. FOV is 90 degrees.
        azimuth = math.atan2(self.x, self.y)
        fov_rad = math.radians(90)
        
        # Normalize azimuth to [0, 1] across FOV
        x_norm = 0.5 + (azimuth / fov_rad)
        
        # Y_pixel: horizon is at 0.4 * img_h. As object gets closer (smaller y), Y_pixel gets larger (lower in image)
        # y represents range down the road.
        # Let's say y ranges from 5m to 80m.
        y_norm = 0.4 + (15.0 / max(1.0, self.y))
        
        # Bounding box size decreases with distance
        box_w = (self.width / max(1.0, self.y)) * img_w * 0.8
        box_h = (self.length / max(1.0, self.y)) * img_h * 0.5
        
        # Clamp coordinates
        x_center = x_norm * img_w
        y_center = y_norm * img_h
        
        x_min = max(0.0, x_center - box_w / 2)
        y_min = max(0.0, y_center - box_h / 2)
        x_max = min(float(img_w), x_center + box_w / 2)
        y_max = min(float(img_h), y_center + box_h / 2)
        
        return {
            "x_min": x_min,
            "y_min": y_min,
            "x_max": x_max,
            "y_max": y_max
        }

class SensorFusionSimulator:
    def __init__(self):
        self.entities: List[Entity] = []
        self.weather = "CLEAR" # CLEAR, RAIN, FOG, DIRTY_LENS
        self.camera_fov = 90.0 # degrees
        self.radar_fov = 120.0 # degrees
        self.max_camera_range = 80.0 # meters
        self.max_radar_range = 120.0 # meters
        self.img_width = 640
        self.img_height = 480
        self.last_update = time.time()
        self.active_fallback_model = False # if True, simulating the robust model performance
        self.enable_clahe = False # CLAHE image sharpening filter config
        
    def set_weather(self, weather: str):
        if weather in ["CLEAR", "RAIN", "FOG", "DIRTY_LENS"]:
            self.weather = weather
            print(f"Simulator weather set to: {weather}")

    def set_fallback_model(self, active: bool):
        self.active_fallback_model = active
        
    def spawn_animal_crossing(self, animal_type: str = "deer"):
        # Start at left of road (-20m), moving right (1.5 - 3.5 m/s) at distance 35m
        y_dist = random.uniform(25.0, 45.0)
        vx = random.uniform(2.5, 4.5)
        # Some slight vertical movement
        vy = random.uniform(-0.5, 0.5)
        entity = Entity(animal_type, x=-22.0, y=y_dist, vx=vx, vy=vy)
        self.entities.append(entity)
        print(f"Spawned crossing {animal_type} at y={y_dist:.1f}m, vx={vx:.1f}m/s")

    def spawn_vehicle(self):
        # Start at y=100m, moving towards camera (vy = -18 m/s, or ~65 km/h) in right lane (x=2.0)
        # or opposite direction starting at y=10m moving away in left lane (x=-2.0)
        if random.choice([True, False]):
            entity = Entity("vehicle", x=2.0, y=100.0, vx=0.0, vy=-20.0)
        else:
            entity = Entity("vehicle", x=-2.0, y=5.0, vx=0.0, vy=18.0)
        self.entities.append(entity)
        print(f"Spawned vehicle at y={entity.y:.1f}m, vy={entity.vy:.1f}m/s")

    def update_entities(self, dt: float):
        # Update and filter out entities that left the scene
        active_entities = []
        for e in self.entities:
            e.update(dt)
            # Filter criteria: out of range (radar max is 120m)
            r = math.sqrt(e.x**2 + e.y**2)
            # Animal completed crossing or car went past camera
            passed_car = (e.type == "vehicle" and e.vy < 0 and e.y < -10) or (e.type == "vehicle" and e.vy > 0 and e.y > 120)
            passed_animal = (e.vx > 0 and e.x > 25) or (e.vx < 0 and e.x < -25)
            
            if r <= self.max_radar_range and not passed_car and not passed_animal:
                active_entities.append(e)
        self.entities = active_entities

        # Auto-spawn logic if scene is empty
        if len(self.entities) == 0:
            if random.random() < 0.05: # 5% chance per frame
                if random.random() < 0.6:
                    self.spawn_vehicle()
                else:
                    self.spawn_animal_crossing(random.choice(["deer", "bear", "coyote"]))

    def get_camera_detections(self) -> List[Dict[str, Any]]:
        detections = []
        
        # Weather effects on confidence
        # Fallback model is less accurate under clear weather (simpler architecture, lower res)
        # but is more robust under degraded conditions (contrast normalizations, IR channel fusion, etc.)
        for e in self.entities:
            r = math.sqrt(e.x**2 + e.y**2)
            azimuth = math.degrees(math.atan2(e.x, e.y))
            
            # Check camera FOV
            if r > self.max_camera_range or abs(azimuth) > (self.camera_fov / 2):
                continue
                
            # Baseline confidence
            if self.active_fallback_model:
                # Robust fallback model: lower baseline, but smaller drop in bad weather
                base_conf = 0.82
                confidence_noise = random.uniform(-0.03, 0.03)
            else:
                # Primary model: high baseline, fragile in bad weather
                base_conf = 0.95
                confidence_noise = random.uniform(-0.02, 0.02)
            
            confidence = base_conf + confidence_noise
            
            # Weather drift degradation
            if self.weather == "RAIN":
                if self.enable_clahe:
                    # CLAHE contrast-sharpening mitigates rain droplets impact
                    confidence -= random.uniform(0.04, 0.10)
                elif self.active_fallback_model:
                    confidence -= 0.05  # Robust model handles rain well
                else:
                    confidence -= random.uniform(0.15, 0.30)  # Significant drop
            elif self.weather == "FOG":
                # Fog attenuation model: exp(-gamma * range)
                if self.enable_clahe:
                    # CLAHE enhances visibility ranges through fog
                    gamma = 0.006 if self.active_fallback_model else 0.01
                else:
                    gamma = 0.015 if self.active_fallback_model else 0.03
                
                confidence *= math.exp(-gamma * r)
                # Drop altogether if confidence is too low
                if confidence < 0.35 and not self.active_fallback_model:
                    continue
            elif self.weather == "DIRTY_LENS":
                # Simulate mud/dirt blocking the left side of camera (azimuth < -10)
                if azimuth < -10:
                    if self.active_fallback_model:
                        confidence -= 0.25 # partially impaired
                    else:
                        continue # Completely missed by primary model
            
            # Ensure boundaries
            confidence = max(0.01, min(1.0, confidence))
            
            # Apply detection threshold for camera (primary = 0.45, fallback = 0.40)
            threshold = 0.40 if self.active_fallback_model else 0.45
            if confidence >= threshold:
                bbox = e.get_camera_bbox(self.img_width, self.img_height)
                
                # Add minor bounding box noise
                bbox_noise_x = random.uniform(-2, 2)
                bbox_noise_y = random.uniform(-2, 2)
                
                detections.append({
                    "id": f"cam_{e.id}", # Camera detection ID
                    "class": e.type,
                    "confidence": float(round(confidence, 3)),
                    "bbox": {
                        "x_min": float(round(bbox["x_min"] + bbox_noise_x, 1)),
                        "y_min": float(round(bbox["y_min"] + bbox_noise_y, 1)),
                        "x_max": float(round(bbox["x_max"] + bbox_noise_x, 1)),
                        "y_max": float(round(bbox["y_max"] + bbox_noise_y, 1)),
                    },
                    "timestamp": time.time()
                })
                
        # Simulate ghost detections (false positives) in rain
        if self.weather == "RAIN" and random.random() < 0.15 and not self.active_fallback_model:
            x_min = random.uniform(50, 500)
            y_min = random.uniform(100, 350)
            detections.append({
                "id": f"cam_ghost_{random.randint(100,999)}",
                "class": random.choice(["deer", "vehicle"]),
                "confidence": float(round(random.uniform(0.46, 0.65), 3)),
                "bbox": {
                    "x_min": x_min,
                    "y_min": y_min,
                    "x_max": x_min + random.uniform(30, 80),
                    "y_max": y_min + random.uniform(30, 80)
                },
                "timestamp": time.time(),
                "is_ghost": True
            })

        return detections

    def get_radar_detections(self) -> List[Dict[str, Any]]:
        detections = []
        for e in self.entities:
            radar_telemetry = e.get_radar_coords()
            r = radar_telemetry["range"]
            az = radar_telemetry["azimuth"]
            v = radar_telemetry["velocity"]
            
            # Check radar FOV & range (radar is active in all weather!)
            if r > self.max_radar_range or abs(az) > (self.radar_fov / 2):
                continue
                
            # Add sensor noise (independent of weather, radar penetrates rain/fog!)
            r_noisy = r + random.normalvariate(0, 0.25)
            az_noisy = az + random.normalvariate(0, 0.4)
            v_noisy = v + random.normalvariate(0, 0.08)
            
            # Add the detection
            detections.append({
                "id": f"rad_{e.id}", # Radar detection ID
                "range": float(round(r_noisy, 2)),
                "azimuth": float(round(az_noisy, 2)),
                "velocity": float(round(v_noisy, 2)),
                "timestamp": time.time()
            })
            
        # Add random false clutter (always present in radar, but easy to filter out)
        if random.random() < 0.1:
            detections.append({
                "id": f"rad_clutter_{random.randint(100, 999)}",
                "range": float(round(random.uniform(10, 100), 2)),
                "azimuth": float(round(random.uniform(-50, 50), 2)),
                "velocity": float(round(random.uniform(-30, 30), 2)),
                "timestamp": time.time(),
                "is_clutter": True
            })
            
        return detections

    def step(self) -> Dict[str, Any]:
        now = time.time()
        dt = now - self.last_update
        # Cap dt to avoid large jumps if server pauses
        if dt > 0.2:
            dt = 0.05
        self.last_update = now
        
        self.update_entities(dt)
        
        camera_data = self.get_camera_detections()
        radar_data = self.get_radar_detections()
        
        # Prepare ground truth positions for debugging/UI
        ground_truth = []
        for e in self.entities:
            ground_truth.append({
                "id": e.id,
                "type": e.type,
                "x": e.x,
                "y": e.y,
                "vx": e.vx,
                "vy": e.vy
            })
            
        return {
            "timestamp": now,
            "weather": self.weather,
            "camera_detections": camera_data,
            "radar_detections": radar_data,
            "ground_truth": ground_truth,
            "active_fallback_model": self.active_fallback_model,
            "enable_clahe": self.enable_clahe
        }

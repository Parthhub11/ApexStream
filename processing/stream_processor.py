import time
import json
import math
import sys
from typing import Dict, Any, List, Tuple
from confluent_kafka import Consumer, Producer, KafkaError

# Configurations
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPICS_TO_CONSUME = ["vehicle-telemetry", "camera-metadata"]
TOPIC_ALERTS = "apexstream-alerts"
CONSUMER_GROUP_ID = "apexstream-stream-processor"

class StreamProcessor:
    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
        # Initialize Kafka Producer for alerts
        producer_conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'apexstream-alert-producer',
            'linger.ms': 0
        }
        self.producer = Producer(producer_conf)
        
        # Initialize Kafka Consumer
        consumer_conf = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': CONSUMER_GROUP_ID,
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True
        }
        self.consumer = Consumer(consumer_conf)
        self.consumer.subscribe(TOPICS_TO_CONSUME)
        
        # Stateful Caches
        # vehicle_id -> {lat, lng, speed_mph, timestamp_ms}
        self.vehicles_cache: Dict[str, Dict[str, Any]] = {}
        
        # camera_id -> {lat, lng, confidences: [(val, timestamp_ms)], last_elk_sighting_ms}
        self.cameras_cache: Dict[int, Dict[str, Any]] = {}
        
        # Alert Rate Limiting (to avoid spamming topics)
        # "vehicle_id_camera_id" -> last_alert_time_sec
        self.last_collision_alert_time: Dict[str, float] = {}
        # camera_id -> last_drift_alert_time_sec
        self.last_drift_alert_time: Dict[int, float] = {}
        
        print(f"[Stream Processor] Initialized. Subscribed to topics: {TOPICS_TO_CONSUME}")
        print(f"[Stream Processor] Alerts will be published to: {TOPIC_ALERTS}")

    def haversine_distance(self, lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        # Distance in meters using Haversine formula
        R = 6371000.0 # Earth radius in meters
        phi1 = math.radians(lat1)
        phi2 = math.radians(lat2)
        dphi = math.radians(lat2 - lat1)
        dlambda = math.radians(lon2 - lon1)
        
        a = math.sin(dphi / 2.0)**2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0)**2
        c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
        return R * c

    def purge_stale_states(self, now_ms: int):
        # 1. Purge vehicle telemetry older than 5 seconds (5000 ms)
        stale_vehicles = []
        for vid, vdata in self.vehicles_cache.items():
            if now_ms - vdata["timestamp"] > 5000:
                stale_vehicles.append(vid)
        for vid in stale_vehicles:
            del self.vehicles_cache[vid]
            
        # 2. Purge camera confidence values older than 30 seconds (30000 ms)
        for cid, cdata in self.cameras_cache.items():
            cdata["confidences"] = [
                (conf, ts) for conf, ts in cdata["confidences"]
                if now_ms - ts <= 30000
            ]

    def process_vehicle_telemetry(self, payload: Dict[str, Any]):
        vid = payload["vehicle_id"]
        vlat = payload["lat"]
        vlng = payload["lng"]
        vts = payload["timestamp"]
        
        # Cache vehicle location
        self.vehicles_cache[vid] = {
            "lat": vlat,
            "lng": vlng,
            "speed_mph": payload["speed_mph"],
            "timestamp": vts
        }
        
        # Requirement 1: Spatial Join (Slide check)
        # Check against camera nodes that have reported a recent elk sighting in the last 5 seconds
        for cid, cdata in self.cameras_cache.items():
            # If camera sighted an elk within last 5 seconds
            last_elk = cdata.get("last_elk_sighting_ms", 0)
            if vts - last_elk <= 5000:
                dist = self.haversine_distance(vlat, vlng, cdata["lat"], cdata["lng"])
                if dist <= 200.0:
                    self.trigger_collision_alert(vid, cid, dist, vts)

    def process_camera_metadata(self, payload: Dict[str, Any]):
        cid = payload["camera_id"]
        clat = payload["lat"]
        clng = payload["lng"]
        obj = payload["detected_object"]
        conf = payload["confidence"]
        cts = payload["timestamp"]
        
        # Ensure camera cache structure
        if cid not in self.cameras_cache:
            self.cameras_cache[cid] = {
                "lat": clat,
                "lng": clng,
                "confidences": [],
                "last_elk_sighting_ms": 0
            }
            
        cdata = self.cameras_cache[cid]
        cdata["lat"] = clat
        cdata["lng"] = clng
        
        # Add confidence to 30-second rolling window
        cdata["confidences"].append((conf, cts))
        
        # If elk is spotted, update sighting timestamp
        if obj == "elk":
            cdata["last_elk_sighting_ms"] = cts
            
            # Requirement 1: Spatial Join (Slide check)
            # Check against active vehicles that updated in the last 5 seconds
            for vid, vdata in self.vehicles_cache.items():
                if cts - vdata["timestamp"] <= 5000:
                    dist = self.haversine_distance(clat, clng, vdata["lat"], vdata["lng"])
                    if dist <= 200.0:
                        self.trigger_collision_alert(vid, cid, dist, cts)
                        
        # Requirement 2: Drift Engine
        # Filter rolling values inside last 30s
        cdata["confidences"] = [
            (c_val, ts) for c_val, ts in cdata["confidences"]
            if cts - ts <= 30000
        ]
        
        # We need a minimum sample size to avoid false alarms on startup
        if len(cdata["confidences"]) >= 8:
            avg_conf = sum(c_val for c_val, _ in cdata["confidences"]) / len(cdata["confidences"])
            if avg_conf < 0.65:
                self.trigger_drift_alert(cid, avg_conf, cts)

    def trigger_collision_alert(self, vehicle_id: str, camera_id: int, dist: float, ts_ms: int):
        now = time.time()
        limiter_key = f"{vehicle_id}_{camera_id}"
        
        # Rate-limit collision alerts to once every 5 seconds per vehicle-camera pair
        if now - self.last_collision_alert_time.get(limiter_key, 0.0) >= 5.0:
            self.last_collision_alert_time[limiter_key] = now
            
            alert = {
                "alert_type": "COLLISION_RISK",
                "vehicle_id": vehicle_id,
                "camera_id": camera_id,
                "distance_meters": float(round(dist, 1)),
                "timestamp": ts_ms,
                "severity": "CRITICAL",
                "description": f"Vehicle {vehicle_id} is within {dist:.1f}m of Camera {camera_id} which has active ELK sightings!"
            }
            
            print(f"\033[91m[ALERT] COLLISION_RISK: Vehicle {vehicle_id} -> Cam {camera_id} ({dist:.1f}m)\033[0m")
            self.publish_alert(alert, key=limiter_key)

    def trigger_drift_alert(self, camera_id: int, avg_conf: float, ts_ms: int):
        now = time.time()
        
        # Rate-limit drift alerts to once every 10 seconds per camera
        if now - self.last_drift_alert_time.get(camera_id, 0.0) >= 10.0:
            self.last_drift_alert_time[camera_id] = now
            
            alert = {
                "alert_type": "ENVIRONMENTAL_DRIFT_ALERT",
                "camera_id": camera_id,
                "rolling_avg_confidence": float(round(avg_conf, 3)),
                "window_seconds": 30,
                "timestamp": ts_ms,
                "severity": "WARNING",
                "description": f"Camera {camera_id} average confidence score dropped to {avg_conf:.3f} over the last 30s. Visual drift detected!"
            }
            
            print(f"\033[93m[ALERT] ENVIRONMENTAL_DRIFT: Cam {camera_id} Rolling Avg: {avg_conf:.3f} (Tanked)\033[0m")
            self.publish_alert(alert, key=str(camera_id))

    def publish_alert(self, alert_payload: Dict[str, Any], key: str):
        try:
            self.producer.produce(
                TOPIC_ALERTS,
                key=key,
                value=json.dumps(alert_payload)
            )
            self.producer.poll(0)
        except Exception as e:
            print(f"[Stream Processor] Failed to publish alert to Kafka: {e}")

    def run(self):
        print("[Stream Processor] Stateful event loop active. Consuming streams...")
        last_purge = time.time()
        
        try:
            while True:
                msg = self.consumer.poll(0.2)
                
                # Run stale cache purge every 2 seconds
                now_sec = time.time()
                if now_sec - last_purge >= 2.0:
                    self.purge_stale_states(int(now_sec * 1000))
                    last_purge = now_sec
                    
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        print(f"[Stream Processor] Consumer error: {msg.error()}")
                        break
                        
                # Parse payload
                try:
                    payload = json.loads(msg.value().decode('utf-8'))
                    topic = msg.topic()
                    
                    if topic == "vehicle-telemetry":
                        self.process_vehicle_telemetry(payload)
                    elif topic == "camera-metadata":
                        self.process_camera_metadata(payload)
                        
                except Exception as e:
                    print(f"[Stream Processor] Error parsing/routing message: {e}")
                    
        except KeyboardInterrupt:
            print("[Stream Processor] Stopping...")
        finally:
            self.consumer.close()
            self.producer.flush(timeout=5.0)
            print("[Stream Processor] Stateful engine terminated.")

if __name__ == "__main__":
    # Test connection and start loop
    try:
        processor = StreamProcessor()
        processor.run()
    except Exception as e:
        print(f"Error starting Stream Processor: {e}")

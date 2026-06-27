import time
import json
import random
import sys
import os
from typing import List, Dict, Any
from confluent_kafka import Producer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_CAMERA = "camera-metadata"
TICK_RATE_HZ = 5.0 # Frequency of ticks per camera

# Sentinel file to check anomaly state if run standalone
ANOMALY_SENTINEL_FILE = "streaming/.anomaly"

class CameraSensorSimulator:
    def __init__(self, camera_id: int, lat: float, lng: float):
        self.camera_id = camera_id
        self.lat = lat
        self.lng = lng
        self.elk_present = False
        self.elk_timer = 0.0

    def step(self, dt: float, anomaly_active: bool) -> Dict[str, Any]:
        # Simulating animal presence cycles (elk appearing and disappearing)
        self.elk_timer -= dt
        if self.elk_timer <= 0:
            # Cycle state: 15% chance of elk appearing, stays for 5-10 seconds
            self.elk_present = not self.elk_present
            self.elk_timer = random.uniform(5.0, 10.0) if self.elk_present else random.uniform(8.0, 20.0)
            
        # Class determination
        detected_object = "none"
        if self.elk_present:
            # If weather is terrible (anomaly), camera might miss the elk (false negative)
            if anomaly_active and random.random() < 0.4:
                detected_object = "none"
            else:
                detected_object = "elk"
        elif anomaly_active and random.random() < 0.1:
            # Fog/rain triggers false positive "elk" detections
            detected_object = "elk"
            
        # Confidence Score Distribution simulation
        if detected_object == "elk":
            if anomaly_active:
                # Tanked confidence score (mean 0.42, std 0.12)
                confidence = random.normalvariate(0.42, 0.12)
            else:
                # Normal healthy confidence score (mean 0.92, std 0.04)
                confidence = random.normalvariate(0.92, 0.04)
        else:
            # For "none" class detections, confidence is usually high that nothing is there
            if anomaly_active:
                confidence = random.uniform(0.5, 0.85) # uncertain background
            else:
                confidence = random.uniform(0.95, 1.0) # highly certain background
                
        confidence = max(0.01, min(1.0, confidence))
        
        return {
            "camera_id": self.camera_id,
            "lat": float(round(self.lat, 6)),
            "lng": float(round(self.lng, 6)),
            "detected_object": detected_object,
            "confidence": float(round(confidence, 3)),
            "timestamp": int(time.time() * 1000)
        }

def delivery_report(err, msg):
    if err is not None:
        pass
    else:
        pass

def check_anomaly_file() -> bool:
    # Check if sentinel file exists in either relative path
    return os.path.exists(ANOMALY_SENTINEL_FILE) or os.path.exists(".anomaly")

def run_camera_stream(stop_event, anomaly_event=None, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
    print("[Camera Stream] Initializing producer...")
    
    # Kafka configuration
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': 'apexstream-camera-producer',
        'queue.buffering.max.messages': 100000,
        'linger.ms': 10
    }
    
    # Attempt to connect to Kafka
    producer = None
    while not stop_event.is_set():
        try:
            producer = Producer(conf)
            producer.list_topics(timeout=3.0)
            print(f"[Camera Stream] Connected to Kafka at {bootstrap_servers}")
            break
        except Exception as e:
            print(f"[Camera Stream] Warning: Kafka not reachable. Retrying in 3s... (Error: {e})")
            time.sleep(3.0)
            
    if stop_event.is_set() or producer is None:
        return

    # Deploy 3 roadside cameras along the Rocky Mountain corridor
    cameras = [
        CameraSensorSimulator(101, 39.7018, -105.3530),
        CameraSensorSimulator(102, 39.7022, -105.3410),
        CameraSensorSimulator(103, 39.7011, -105.3620)
    ]
    
    last_tick = time.time()
    dt = 1.0 / TICK_RATE_HZ
    
    print(f"[Camera Stream] Starting transmission of {len(cameras)} cameras at {TICK_RATE_HZ}Hz...")
    
    try:
        while not stop_event.is_set():
            now = time.time()
            elapsed = now - last_tick
            
            if elapsed >= dt:
                last_tick = now
                
                # Check anomaly state (either from shared event or sentinel file)
                anomaly_active = False
                if anomaly_event is not None:
                    anomaly_active = anomaly_event.is_set()
                else:
                    anomaly_active = check_anomaly_file()
                
                for cam in cameras:
                    payload = cam.step(elapsed, anomaly_active)
                    
                    # Serialize and publish
                    try:
                        producer.produce(
                            TOPIC_CAMERA,
                            key=str(payload["camera_id"]),
                            value=json.dumps(payload),
                            on_delivery=delivery_report
                        )
                    except BufferError:
                        producer.poll(0.1)
                    except Exception as e:
                        print(f"[Camera Stream] Produce error: {e}")
                        
                producer.poll(0)
                
            time.sleep(0.01)
            
    except KeyboardInterrupt:
        pass
    finally:
        print("[Camera Stream] Flushing Kafka queue and shutting down...")
        if producer:
            producer.flush(timeout=5.0)
        print("[Camera Stream] Thread exited.")

if __name__ == "__main__":
    # If run standalone
    from threading import Event
    run_camera_stream(Event())

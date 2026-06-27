import time
import json
import random
import sys
import math
from typing import List, Dict, Any
from confluent_kafka import Producer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_VEHICLE = "vehicle-telemetry"
NUM_VEHICLES = 5
TICK_RATE_HZ = 10.0 # Frequency of updates per vehicle

class VehicleSimulator:
    def __init__(self, vehicle_id: str):
        self.id = vehicle_id
        # Center near Rocky Mountain wildlife crossing corridor (I-70 Colorado)
        self.lat = 39.7015 + random.uniform(-0.01, 0.01)
        self.lng = -105.3520 + random.uniform(-0.01, 0.01)
        self.speed_mph = random.uniform(55.0, 75.0)
        # Heading: roughly eastbound (approx 85 degrees)
        self.heading_rad = math.radians(random.uniform(80.0, 90.0))

    def step(self, dt: float):
        # 1 mph = 0.44704 m/s
        speed_mps = self.speed_mph * 0.44704
        
        # Approximate latitude/longitude degree changes:
        # 1 deg latitude = 111,000 meters
        # 1 deg longitude = 111,000 * cos(lat) meters
        lat_meters_per_deg = 111000.0
        lng_meters_per_deg = 111000.0 * math.cos(math.radians(self.lat))
        
        # Calculate displacement
        dx = speed_mps * dt * math.sin(self.heading_rad) # Easting
        dy = speed_mps * dt * math.cos(self.heading_rad) # Northing
        
        self.lat += dy / lat_meters_per_deg
        self.lng += dx / lng_meters_per_deg
        
        # Add tiny speed adjustments for natural flow
        self.speed_mph += random.uniform(-1.0, 1.0)
        self.speed_mph = max(45.0, min(85.0, self.speed_mph))
        
        # Reset if vehicles drive out of corridor bounds
        if self.lng > -105.20: # crossed the corridor zone
            self.lng = -105.50
            self.lat = 39.7015 + random.uniform(-0.005, 0.005)

    def get_telemetry(self) -> Dict[str, Any]:
        return {
            "vehicle_id": self.id,
            "lat": float(round(self.lat, 6)),
            "lng": float(round(self.lng, 6)),
            "speed_mph": float(round(self.speed_mph, 1)),
            "timestamp": int(time.time() * 1000)
        }

def delivery_report(err, msg):
    if err is not None:
        pass # Silently drop or handle errors to avoid terminal clutter in high-frequency
    else:
        # Success
        pass

def run_vehicle_stream(stop_event, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
    print("[Vehicle Stream] Initializing producer...")
    
    # Kafka configuration
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': 'apexstream-vehicle-producer',
        'queue.buffering.max.messages': 100000,
        'linger.ms': 10 # small buffer delay to batch high-frequency messages
    }
    
    # Attempt to connect to Kafka
    producer = None
    while not stop_event.is_set():
        try:
            producer = Producer(conf)
            # Test connection by sending list_topics query
            producer.list_topics(timeout=3.0)
            print(f"[Vehicle Stream] Connected to Kafka at {bootstrap_servers}")
            break
        except Exception as e:
            print(f"[Vehicle Stream] Warning: Kafka not reachable. Retrying in 3s... (Error: {e})")
            time.sleep(3.0)
            
    if stop_event.is_set() or producer is None:
        return

    # Spawn vehicles
    vehicles = [VehicleSimulator(f"CAR_{i:03d}") for i in range(NUM_VEHICLES)]
    last_tick = time.time()
    dt = 1.0 / TICK_RATE_HZ
    
    print(f"[Vehicle Stream] Starting transmission of {NUM_VEHICLES} vehicles at {TICK_RATE_HZ}Hz...")
    
    try:
        while not stop_event.is_set():
            now = time.time()
            elapsed = now - last_tick
            
            if elapsed >= dt:
                last_tick = now
                
                for v in vehicles:
                    v.step(elapsed)
                    payload = v.get_telemetry()
                    
                    # Serialize and publish
                    try:
                        producer.produce(
                            TOPIC_VEHICLE,
                            key=payload["vehicle_id"],
                            value=json.dumps(payload),
                            on_delivery=delivery_report
                        )
                    except BufferError:
                        producer.poll(0.1) # queue full, poll for callbacks
                    except Exception as e:
                        print(f"[Vehicle Stream] Produce error: {e}")
                        
                # Serve delivery queue callbacks
                producer.poll(0)
                
            # Yield CPU
            time.sleep(0.01)
            
    except KeyboardInterrupt:
        pass
    finally:
        print("[Vehicle Stream] Flushing Kafka queue and shutting down...")
        if producer:
            producer.flush(timeout=5.0)
        print("[Vehicle Stream] Thread exited.")

if __name__ == "__main__":
    # If run standalone
    from threading import Event
    run_vehicle_stream(Event())

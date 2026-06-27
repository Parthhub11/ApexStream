import time
import json
import urllib.request
import urllib.error
from confluent_kafka import Consumer, KafkaError

# Configurations
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_ALERTS = "apexstream-alerts"
CONSUMER_GROUP_ID = "apexstream-fallback-handler"
EDGE_NODE_API_URL = "http://localhost:8000/api/camera/config"

class FallbackWebhookListener:
    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
        # Configure Kafka Consumer
        conf = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': CONSUMER_GROUP_ID,
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True
        }
        self.consumer = Consumer(conf)
        self.consumer.subscribe([TOPIC_ALERTS])
        print(f"[Fallback Handler] Listening on topic '{TOPIC_ALERTS}' for drift alerts...")

    def trigger_clahe_remediation(self, camera_id: int):
        print(f"\033[96m[MLOps Action] ENVIRONMENTAL_DRIFT_ALERT detected for Cam {camera_id}.\033[0m")
        print(f"[MLOps Action] Triggering Airflow fallback DAG / zero-downtime container update...")
        
        # Prepare API payload
        payload = {
            "camera_id": camera_id,
            "enable_clahe": True
        }
        data = json.dumps(payload).encode('utf-8')
        
        # Dispatch POST request to the local Edge Node API
        req = urllib.request.Request(
            EDGE_NODE_API_URL,
            data=data,
            headers={'Content-Type': 'application/json'},
            method='POST'
        )
        
        try:
            with urllib.request.urlopen(req, timeout=3.0) as response:
                res_body = response.read().decode('utf-8')
                res_json = json.loads(res_body)
                print(f"\033[92m[MLOps Action] API Response: {res_json}\033[0m")
                print(f"\033[92m[MLOps Action] Remediation successful: Image-sharpening CLAHE filter activated on Edge Camera {camera_id}!\033[0m\n")
        except urllib.error.URLError as e:
            print(f"\033[91m[MLOps Action] Error: Failed to contact Edge Node API at {EDGE_NODE_API_URL}: {e}\033[0m\n")
        except Exception as e:
            print(f"\033[91m[MLOps Action] Error applying remediation: {e}\033[0m\n")

    def run(self):
        try:
            while True:
                msg = self.consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        print(f"[Fallback Handler] Consumer error: {msg.error()}")
                        break
                
                # Parse Alert Message
                try:
                    alert = json.loads(msg.value().decode('utf-8'))
                    alert_type = alert.get("alert_type")
                    
                    if alert_type == "ENVIRONMENTAL_DRIFT_ALERT":
                        camera_id = alert.get("camera_id")
                        if camera_id:
                            self.trigger_clahe_remediation(camera_id)
                            
                except Exception as e:
                    print(f"[Fallback Handler] Error parsing alert message: {e}")
                    
        except KeyboardInterrupt:
            print("[Fallback Handler] Shutting down...")
        finally:
            self.consumer.close()
            print("[Fallback Handler] Stopped.")

if __name__ == "__main__":
    try:
        listener = FallbackWebhookListener()
        listener.run()
    except Exception as e:
        print(f"Error starting Fallback Handler: {e}")

import time
import sys
import os
from threading import Thread, Event
from streaming.producer_vehicle import run_vehicle_stream
from streaming.producer_camera import run_camera_stream

# Shared signals
stop_event = Event()
anomaly_event = Event()
ANOMALY_SENTINEL = "streaming/.anomaly"

def console_controller():
    # Ensure sentinel is clean on start
    if os.path.exists(ANOMALY_SENTINEL):
        try:
            os.remove(ANOMALY_SENTINEL)
        except Exception:
            pass

    print("\n" + "="*60)
    print(" APEXSTREAM // KAFKA TELEMETRY PRODUCER ORCHESTRATOR")
    print("="*60)
    print(" Commands:")
    print("   [anomaly]  - Trigger weather degradation (tank camera confidence)")
    print("   [normal]   - Restore clear weather (high confidence)")
    print("   [exit]     - Cleanly shutdown and exit streams")
    print("="*60)
    print("Status: RUNNING | Weather: CLEAR\n")

    try:
        while not stop_event.is_set():
            cmd = input("ApexStream-Kafka> ").strip().lower()
            
            if cmd == "exit":
                print("\nInitiating shutdown signal...")
                stop_event.set()
                break
            elif cmd == "anomaly":
                anomaly_event.set()
                # Write sentinel file for external standalone processes
                try:
                    with open(ANOMALY_SENTINEL, "w") as f:
                        f.write("active")
                except Exception as e:
                    print(f"Error writing sentinel: {e}")
                print("\n>>> ANOMALY ACTIVATED: Forcing confidence scores to tank! (Simulating Fog/Snow) <<<\n")
            elif cmd == "normal":
                anomaly_event.clear()
                # Remove sentinel file
                if os.path.exists(ANOMALY_SENTINEL):
                    try:
                        os.remove(ANOMALY_SENTINEL)
                    except Exception:
                        pass
                print("\n>>> ANOMALY DEACTIVATED: Weather clearing. Restoring high confidence. <<<\n")
            else:
                if cmd:
                    print(f"Unknown command: '{cmd}'. Try 'anomaly', 'normal', or 'exit'.")
            
            time.sleep(0.1)
    except KeyboardInterrupt:
        print("\nShutdown signal received.")
        stop_event.set()

def main():
    # 1. Start Vehicle Telemetry Producer thread
    vehicle_thread = Thread(
        target=run_vehicle_stream,
        args=(stop_event,),
        kwargs={"bootstrap_servers": "localhost:9092"},
        daemon=True
    )
    
    # 2. Start Camera YOLO Metadata Producer thread
    camera_thread = Thread(
        target=run_camera_stream,
        args=(stop_event, anomaly_event),
        kwargs={"bootstrap_servers": "localhost:9092"},
        daemon=True
    )
    
    # Start threads
    vehicle_thread.start()
    camera_thread.start()
    
    # 3. Start interactive console block in main thread
    console_controller()
    
    # Wait for producers to flush and exit
    print("Waiting for streaming threads to terminate...")
    vehicle_thread.join(timeout=3.0)
    camera_thread.join(timeout=3.0)
    
    # Final cleanup of sentinel
    if os.path.exists(ANOMALY_SENTINEL):
        try:
            os.remove(ANOMALY_SENTINEL)
        except Exception:
            pass
            
    print("ApexStream Kafka Producers successfully shutdown.")

if __name__ == "__main__":
    main()

# ▲ APEXSTREAM

> **Real-Time Multi-Modal Sensor Fusion & Edge Drift Pipeline for Wildlife-Vehicle Collision Prevention.**
> Built using FastAPI, WebSockets, Apache Kafka, PyDeck, and Streamlit. Fully containerized local broker stack.

---

## 🌲 The Real-World Problem

Smart infrastructure (such as wildlife crossing monitors or smart highway intersections) relies on deep learning computer vision models deployed on "edge" hardware (like NVIDIA Jetson or Raspberry Pi). 

1. **Environmental Drift**: Rain, fog, snow, or a muddy camera lens degrades image quality, causing model detection confidence to plummet silently.
2. **Network Constraints**: You cannot stream raw 4K video back to the cloud from a mountain highway to monitor accuracy.
3. **Multi-Modal Discrepancy**: Radar/Lidar sensors continue to detect physical objects in extreme weather, while the camera model goes blind.

**ApexStream** solves this by performing low-latency spatial-temporal joins, monitoring confidence distribution shifts (environmental drift) locally, and triggering closed-loop automated remediations at the edge (loading noise-resilient weights, activating roadside warning lights, and turning on image-sharpening matrices).

---

## 🏗️ System Architecture

```mermaid
graph TD
    %% Sensory Streams
    subgraph Edge Sensors Simulator
        CamSim[Camera Sensor Simulator] -->|JSON detections| KafkaBroker[(Kafka Broker)]
        RadarSim[Radar Sensor Simulator] -->|JSON telemetry| KafkaBroker
        EnvControl[Environmental Controller] -->|Drift: Rain/Fog/Lens Smudge| CamSim
    end
    
    %% Kafka Topics
    subgraph Kafka Messaging Bus
        KafkaBroker -->|Topic: vehicle-telemetry| StreamProcessor[stream_processor.py]
        KafkaBroker -->|Topic: camera-metadata| StreamProcessor
    end

    %% Stateful Processor
    subgraph Stateful Event Processing
        StreamProcessor -->|Slide: 5s / Join: <200m| SpatialJoiner[Spatial Haversine Joiner]
        StreamProcessor -->|Window: 30s / Conf: <0.65| DriftDetector[Rolling Avg Engine]
        
        SpatialJoiner -->|COLLISION_RISK| AlertsTopic[Topic: apexstream-alerts]
        DriftDetector -->|ENVIRONMENTAL_DRIFT_ALERT| AlertsTopic
    end

    %% MLOps Webhook & Remediation
    subgraph Webhook Remediation Loop
        AlertsTopic -->|Drift Alert| FallbackHandler[fallback_handler.py]
        FallbackHandler -->|HTTP POST /api/camera/config| EdgeServer[FastAPI Server]
        EdgeServer -->|enable_clahe: true| CamSim
    end

    %% Observability Control Rooms
    subgraph User Control Rooms
        EdgeServer -->|WebSocket Stream| WebUI[FastAPI Web Dashboard: Port 8000]
        AlertsTopic -->|Consumer Stream| StreamlitUI[Streamlit Control Room: Port 8501]
    end
```

---

## 📂 Repository Structure

```
ApexStream/
├── backend/
│   ├── main.py              # FastAPI server, WebSocket telemetry loop, REST config APIs
│   ├── pipeline.py          # Math joiner, KS-test drift detector, fallback state machine
│   ├── simulator.py         # Multi-modal entity spawner and weather degradation generator
│   └── test_pipeline.py     # 7-case unit test suite verifying math and state logic
├── frontend/
│   ├── index.html           # HTML5 layout grid for Edge MLOps Web UI
│   ├── style.css            # Cyber-Forest themed stylesheet (glassmorphism, glows)
│   └── app.js               # Canvas draw loop (swaying pines, vector wireframes, sonar)
├── streaming/
│   ├── producer_vehicle.py  # Streams simulated vehicle telemetry (Stream A) to Kafka
│   ├── producer_camera.py   # Streams YOLO object detections (Stream B) with anomaly hook
│   └── run_producers.py     # Threaded CLI launcher with interactive anomaly toggles
├── processing/
│   ├── stream_processor.py  # Stateful consumer performing Haversine joins & rolling averages
│   └── fallback_handler.py  # Webhook consumer executing HTTP CLAHE fixes on edge nodes
├── dashboard/
│   └── control_room.py      # Streamlit Control Room UI featuring 3D PyDeck sensory maps
├── docker-compose.yml       # KRaft single-node Kafka broker and admin UI configurations
├── requirements.txt         # Project dependencies (confluent-kafka, streamlit, scipy, etc.)
├── run.py                   # Automatic dependencies bootstrap and FastAPI web launcher
└── README.md                # This manual
```

---

## ⚙️ Core Technical Algorithms

### 1. Spatial-Temporal Haversine Joiner
To associate unsynchronized telemetry, the system maps camera and radar coordinate sets to a unified road grid. Distances are computed using the Haversine formula:

$$d = 2R \arcsin \left( \sqrt{\sin^2\left(\frac{\Delta \text{lat}}{2}\right) + \cos(\text{lat}_1)\cos(\text{lat}_2)\sin^2\left(\frac{\Delta \text{lng}}{2}\right)} \right)$$

If a vehicle is within $200$ meters of a camera node reporting active wildlife (`elk`) sighting inside a sliding $5$-second temporal window, the processor emits a `COLLISION_RISK` alert.

### 2. Kolmogorov-Smirnov (K-S) Drift Engine
Camera confidence scores are monitored using a rolling buffer of 50 samples. To detect weather-induced distribution shifts, the pipeline compares the rolling cumulative distribution function $F(x)$ against a pre-calibrated clear-weather baseline $F_0(x)$ by computing the maximum vertical distance $D$:

$$D = \sup_{x} |F(x) - F_0(x)|$$

If $D \ge 0.32$ and the $p$-value $< 0.05$, the system triggers a statistical drift fallback, switching the edge camera to noise-resilient robust weights.

### 3. Closed-Loop Webhook Remediation
On detecting a confidence drift alert, the asynchronous [fallback_handler.py](file:///c:/Users/kemse/OneDrive/Desktop/ApexStream/processing/fallback_handler.py) catches the event and triggers a POST configuration patch to `/api/camera/config`. This turns on a simulated **CLAHE (Contrast Limited Adaptive Histogram Equalization)** image-sharpening matrix at the edge, reducing rain/fog penalties and causing the K-S score to recover.

---

## 🚀 Quick Start Guide

### Prerequisites
* **Python**: Python 3.8 or higher.
* **Docker**: Docker Desktop must be running.

---

### Step 1: Start the Kafka Cluster
From the root directory, spin up the Zookeeper-less Kafka broker and Admin UI console:
```bash
docker compose up -d
```
* The Kafka broker runs locally on `localhost:9092`.
* The Web UI console is accessible in your browser at `http://localhost:8080` (where you can inspect topics and messages).

---

### Step 2: Install Dependencies & Start FastAPI Edge UI
In your first terminal, run:
```bash
python run.py
```
This launcher checks and installs requirements from `requirements.txt` and starts the FastAPI server.
* Open your browser and navigate to **`http://localhost:8000`**.
* You will see the **Cyber-Forest Web UI** drawing the perspective highway (with swaying pine trees), radar sonar scans, and the MLOps ledger.

---

### Step 3: Run the Stateful Stream Processor & Fallback Handler
Open two new terminal windows and start the background MLOps logic:

* **Terminal 3 (Stateful Processor)**:
  ```bash
  python processing/stream_processor.py
  ```
* **Terminal 4 (Remediation Handler)**:
  ```bash
  python processing/fallback_handler.py
  ```

---

### Step 4: Start Telemetry Streams (Orchestration CLI)
Open a fifth terminal window and launch the high-frequency producers:
```bash
python streaming/run_producers.py
```
This will start publishing vehicle locations and camera frames to the topics. 

---

### Step 5: Start the Streamlit Control Room Dashboard
Open a sixth terminal window and start the 3D GIS monitor:
```bash
streamlit run dashboard/control_room.py
```
This opens a new tab at **`http://localhost:8501`** showing the 3D PyDeck map, pipeline latency indicators, and scrolling alerts.

---

## 🧪 Verifying the Self-Healing System

1. In the **Producers Terminal** (Terminal 5), type:
   ```bash
   anomaly
   ```
   Press Enter. This degrades the weather (fog/rain).
2. Watch the **Streamlit Dashboard** and **Edge Web UI**:
   * Camera confidence scores drop.
   * K-S drift score climbs above `0.32` and triggers fallback model weights.
   * An `ENVIRONMENTAL_DRIFT_ALERT` is published.
   * The **Fallback Handler** (Terminal 4) consumes it and posts a config update to the edge API.
   * **CLAHE Pre-processing turns ON**: The visual fog layers thin out on the browser canvas, confidence scores recover above `0.65`, and the system state returns to `NORMAL` automatically.
3. In Terminal 5, type `normal` to clear the weather (which resets the CLAHE filter back to `OFF`).

---

## 🛡️ Automated Unit Tests
To run the full suite of automated unit tests validating the math joiner, drift statistics, and state transitions, run:
```bash
python -m unittest backend.test_pipeline
```
All tests run locally in under 20 milliseconds with zero external dependencies.

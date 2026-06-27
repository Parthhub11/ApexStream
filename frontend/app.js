// ApexStream Frontend Application Client

let ws = null;
let reconnectTimer = null;
let uptimeSeconds = 0;
let baselineConfidences = [];
let recentTelemetryHistory = []; // holds historical data for the line chart (max 50 points)
let lastMessageTime = null;
let pingTime = null;
let currentUptimeTimer = null;

// Road animation offset
let roadDashOffset = 0;

// Sonar angle for the radar canvas
let sonarSweepAngle = 0;

// Initialize app on load
window.addEventListener('DOMContentLoaded', () => {
    connectWebSocket();
    startUptimeCounter();
    
    // Set up canvas resize configurations if needed
    initCanvases();
});

function startUptimeCounter() {
    if (currentUptimeTimer) clearInterval(currentUptimeTimer);
    currentUptimeTimer = setInterval(() => {
        uptimeSeconds++;
        const hrs = String(Math.floor(uptimeSeconds / 3600)).padStart(2, '0');
        const mins = String(Math.floor((uptimeSeconds % 3600) / 60)).padStart(2, '0');
        const secs = String(uptimeSeconds % 60).padStart(2, '0');
        document.getElementById('system-uptime').innerText = `${hrs}:${mins}:${secs}`;
    }, 1000);
}

function connectWebSocket() {
    const wsProtocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${wsProtocol}//${window.location.host}/ws`;
    
    console.log(`Connecting to WebSocket: ${wsUrl}`);
    ws = new WebSocket(wsUrl);
    
    ws.onopen = () => {
        console.log('WebSocket connected.');
        document.getElementById('network-status').innerText = 'CONNECTED';
        document.getElementById('network-status').className = 'val text-success';
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = null;
        }
        // Send a ping every 3 seconds to measure latency
        setInterval(sendPing, 3000);
    };
    
    ws.onmessage = (event) => {
        const msg = JSON.parse(event.data);
        
        if (msg.type === 'init') {
            baselineConfidences = msg.baseline_confidences;
            loadAlertsHistory(msg.alerts_history);
        } else if (msg.type === 'telemetry') {
            handleTelemetry(msg);
        } else if (msg.type === 'pong') {
            const latency = Date.now() - pingTime;
            document.getElementById('socket-latency').innerText = `${latency} ms`;
        }
    };
    
    ws.onclose = () => {
        console.warn('WebSocket closed. Retrying connection...');
        document.getElementById('network-status').innerText = 'DISCONNECTED';
        document.getElementById('network-status').className = 'val text-alert';
        document.getElementById('socket-latency').innerText = '-- ms';
        
        // Retry connection in 2 seconds
        if (!reconnectTimer) {
            reconnectTimer = setTimeout(connectWebSocket, 2000);
        }
    };
    
    ws.onerror = (err) => {
        console.error('WebSocket error:', err);
    };
}

function sendPing() {
    if (ws && ws.readyState === WebSocket.OPEN) {
        pingTime = Date.now();
        ws.send(JSON.stringify({ action: "ping" }));
    }
}

// User Actions triggered by buttons
function setWeather(weatherVal) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ action: "set_weather", value: weatherVal }));
    }
    
    // Update active button state
    document.querySelectorAll('.btn-weather').forEach(btn => {
        btn.classList.remove('active');
    });
    
    const activeBtnMap = {
        'CLEAR': 'btn-clear',
        'RAIN': 'btn-rain',
        'FOG': 'btn-fog',
        'DIRTY_LENS': 'btn-dirty'
    };
    
    const activeBtnId = activeBtnMap[weatherVal];
    if (activeBtnId) {
        document.getElementById(activeBtnId).classList.add('active');
    }
}

function spawnEntity(entityType) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ action: "spawn_animal", value: entityType }));
    }
}

function resetDrift() {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ action: "reset_drift" }));
    }
    recentTelemetryHistory = [];
}

// Load prior alerts on startup
function loadAlertsHistory(alerts) {
    const list = document.getElementById('alerts-log-list');
    list.innerHTML = '';
    if (alerts.length === 0) {
        list.innerHTML = '<div class="log-placeholder">Waiting for telemetry drift alerts...</div>';
        return;
    }
    alerts.forEach(addAlertToLog);
}

// Append new alert to UI list
function addAlertToLog(alert) {
    const list = document.getElementById('alerts-log-list');
    
    // Remove placeholder if present
    const placeholder = list.querySelector('.log-placeholder');
    if (placeholder) {
        placeholder.remove();
    }
    
    const dateStr = new Date(alert.timestamp * 1000).toISOString().split('T')[1].substring(0, 8);
    const entry = document.createElement('div');
    entry.className = `log-entry severity-${alert.severity.toLowerCase()}`;
    
    entry.innerHTML = `
        <div class="log-header-line">
            <span class="log-time">[${dateStr}]</span>
            <span class="log-tag">SYSTEM_${alert.severity}</span>
        </div>
        <div class="log-desc">${alert.fallback_action_taken}</div>
        <code class="log-json">${JSON.stringify(alert.metrics)}</code>
    `;
    
    list.insertBefore(entry, list.firstChild);
    
    // Limit elements inside log
    while (list.children.length > 30) {
        list.lastChild.remove();
    }
}

// Process the raw telemetry payload
function handleTelemetry(frame) {
    // 1. Update text metadata labels
    document.getElementById('current-weather-badge').innerText = `WEATHER: ${frame.weather}`;
    
    // Update CLAHE badge
    const claheBadge = document.getElementById('clahe-status-badge');
    if (claheBadge) {
        if (frame.enable_clahe) {
            claheBadge.innerText = 'CLAHE: ACTIVE';
            claheBadge.style.color = '#00e676';
            claheBadge.style.borderColor = 'rgba(0, 230, 118, 0.4)';
            claheBadge.style.boxShadow = '0 0 10px rgba(0, 230, 118, 0.3)';
        } else {
            claheBadge.innerText = 'CLAHE: OFF';
            claheBadge.style.color = '#8b9bb4';
            claheBadge.style.borderColor = 'rgba(255, 255, 255, 0.08)';
            claheBadge.style.boxShadow = 'none';
        }
    }
    document.getElementById('cam-det-count').innerText = `Detections: ${frame.camera_detections.length}`;
    
    // Filter out clutter radar counts for display
    const cleanRadCount = frame.radar_detections.filter(r => !r.is_clutter).length;
    document.getElementById('rad-det-count').innerText = `Targets: ${cleanRadCount}`;
    
    // Drift metrics text
    const dm = frame.drift_metrics;
    document.getElementById('stat-drift-prob').innerText = `${Math.round(dm.ks_statistic * 100)}%`;
    
    // Count active warning hazards (objects with TTI > 0 and TTI < 4.0, or wildlife on road)
    const activeHazards = frame.fused_objects.filter(o => o.tti > 0 && o.tti < 5.0).length;
    document.getElementById('stat-active-hazards').innerText = activeHazards;
    if (activeHazards > 0) {
        document.getElementById('stat-active-hazards').className = "mini-val text-alert";
    } else {
        document.getElementById('stat-active-hazards').className = "mini-val";
    }
    
    // Compute Join rate: fused_count / max(1, camera_count) or agreement ratio
    const agreementPercent = Math.round(dm.sensor_agreement * 100);
    document.getElementById('stat-join-rate').innerText = `${agreementPercent}%`;
    
    // System Fallback State logic
    updateStateCard(frame.fallback_state);
    
    // Handle alert dispatching
    if (frame.new_alert) {
        addAlertToLog(frame.new_alert);
    }
    
    // 2. Add data point to historical line chart
    recentTelemetryHistory.push({
        ks: dm.ks_statistic,
        agree: dm.sensor_agreement,
        timestamp: frame.timestamp
    });
    if (recentTelemetryHistory.length > 50) {
        recentTelemetryHistory.shift();
    }
    
    // 3. Render Canvas Views
    renderCameraView(frame);
    renderRadarView(frame);
    renderDriftCharts(frame);
}

// UI Styling updates based on system state
function updateStateCard(state) {
    const card = document.getElementById('state-card');
    const stateVal = document.getElementById('system-state-val');
    const stateDesc = document.getElementById('state-desc');
    const badge = document.getElementById('active-model-badge');
    
    card.className = "fallback-state-card";
    
    if (state === "NORMAL") {
        card.classList.add("state-normal");
        stateVal.innerText = "NORMAL";
        stateDesc.innerText = "Edge nodes running primary deep learning weights. Sensor streams fully synchronized.";
        
        badge.innerText = "PRIMARY DL MODEL";
        badge.style.background = "rgba(0, 229, 255, 0.1)";
        badge.style.borderColor = "var(--color-cyan)";
        badge.style.color = "var(--color-cyan)";
        
    } else if (state === "FALLBACK_MODEL") {
        card.classList.add("state-fallback");
        stateVal.innerText = "FALLBACK MODEL";
        stateDesc.innerText = "Environmental noise detected. Switched to noise-resilient Robust Fallback model weights.";
        
        badge.innerText = "FALLBACK ROBUST MODEL";
        badge.style.background = "rgba(255, 145, 0, 0.1)";
        badge.style.borderColor = "var(--color-amber)";
        badge.style.color = "var(--color-amber)";
        
    } else if (state === "ACTIVE_WARNING") {
        card.classList.add("state-warning");
        stateVal.innerText = "ACTIVE WARNING";
        stateDesc.innerText = "Extreme visual occlusion detected. Activating roadside alerts, high-intensity warnings, and radar bypass.";
        
        badge.innerText = "SENSOR BYPASS ACTIVE";
        badge.style.background = "rgba(255, 23, 68, 0.1)";
        badge.style.borderColor = "var(--color-red)";
        badge.style.color = "var(--color-red)";
    }
}

// Canvas Initialization
function initCanvases() {
    // Canvas sizing setup if needed (fixed aspect ratio handled in CSS)
}

// Render simulated camera feed
function renderCameraView(frame) {
    const canvas = document.getElementById('camera-canvas');
    const ctx = canvas.getContext('2d');
    const w = canvas.width;
    const h = canvas.height;
    
    // Clear canvas
    ctx.fillStyle = '#060a0f';
    ctx.fillRect(0, 0, w, h);
    
    // 1. Draw Road / Environment
    ctx.save();
    
    // Draw sky/horizon background
    ctx.fillStyle = '#0c121c';
    ctx.fillRect(0, 0, w, h * 0.4);
    
    // Draw horizon line
    ctx.strokeStyle = '#1b263b';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, h * 0.4);
    ctx.lineTo(w, h * 0.4);
    ctx.stroke();
    
    // Draw mountains in background
    ctx.fillStyle = '#080c14';
    ctx.beginPath();
    ctx.moveTo(0, h * 0.4);
    ctx.lineTo(100, h * 0.3);
    ctx.lineTo(250, h * 0.4);
    ctx.lineTo(400, h * 0.25);
    ctx.lineTo(550, h * 0.4);
    ctx.lineTo(w, h * 0.4);
    ctx.closePath();
    ctx.fill();

    // Draw swaying pine forest in the background (perspective scaling)
    const timeVal = Date.now() / 800;
    // Left forest
    drawSwayingPine(ctx, 40, h * 0.42, 35, Math.sin(timeVal + 40) * 2.2);
    drawSwayingPine(ctx, 90, h * 0.41, 28, Math.sin(timeVal + 90) * 1.8);
    drawSwayingPine(ctx, 140, h * 0.405, 22, Math.sin(timeVal + 140) * 1.4);
    drawSwayingPine(ctx, 195, h * 0.402, 16, Math.sin(timeVal + 195) * 1.0);
    drawSwayingPine(ctx, 240, h * 0.401, 10, Math.sin(timeVal + 240) * 0.6);
    
    // Right forest
    drawSwayingPine(ctx, w - 40, h * 0.42, 35, Math.sin(timeVal + 500) * 2.2);
    drawSwayingPine(ctx, w - 90, h * 0.41, 28, Math.sin(timeVal + 550) * 1.8);
    drawSwayingPine(ctx, w - 140, h * 0.405, 22, Math.sin(timeVal + 600) * 1.4);
    drawSwayingPine(ctx, w - 195, h * 0.402, 16, Math.sin(timeVal + 650) * 1.0);
    drawSwayingPine(ctx, w - 240, h * 0.401, 10, Math.sin(timeVal + 700) * 0.6);
    
    // Draw road polygon extending to perspective horizon (vanishing point is (320, 192))
    const roadColor = frame.weather === "RAIN" ? '#080b0f' : '#10141a';
    ctx.fillStyle = roadColor;
    ctx.beginPath();
    ctx.moveTo(310, h * 0.4);
    ctx.lineTo(330, h * 0.4);
    ctx.lineTo(w - 60, h);
    ctx.lineTo(60, h);
    ctx.closePath();
    ctx.fill();
    
    // Draw road borders (shoulder lines)
    ctx.strokeStyle = '#3e4e68';
    ctx.lineWidth = 2;
    ctx.beginPath();
    ctx.moveTo(310, h * 0.4);
    ctx.lineTo(60, h);
    ctx.moveTo(330, h * 0.4);
    ctx.lineTo(w - 60, h);
    ctx.stroke();
    
    // Draw road dashed center line (animated)
    ctx.strokeStyle = '#8b9bb4';
    ctx.lineWidth = 1.5;
    ctx.setLineDash([10, 15]);
    ctx.lineDashOffset = -roadDashOffset;
    ctx.beginPath();
    ctx.moveTo(320, h * 0.4);
    ctx.lineTo(320, h);
    ctx.stroke();
    ctx.setLineDash([]); // reset dash
    
    // Animate road lines if vehicle is in the scene (simulating camera forward motion)
    const hasMovingVehicle = frame.ground_truth.some(e => e.type === 'vehicle');
    if (hasMovingVehicle) {
        roadDashOffset = (roadDashOffset + 2.5) % 25;
    }
    
    ctx.restore();
    
    // 2. Draw Camera Detections
    // Ghost detections
    frame.camera_detections.forEach(det => {
        if (det.is_ghost) {
            ctx.strokeStyle = 'rgba(224, 64, 251, 0.4)'; // hollow magenta dashed box
            ctx.setLineDash([4, 4]);
            ctx.lineWidth = 1.5;
            ctx.strokeRect(det.bbox.x_min, det.bbox.y_min, det.bbox.x_max - det.bbox.x_min, det.bbox.y_max - det.bbox.y_min);
            ctx.setLineDash([]);
            
            ctx.fillStyle = 'rgba(224, 64, 251, 0.6)';
            ctx.font = '9px JetBrains Mono';
            ctx.fillText(`ANOMALY: ${Math.round(det.confidence * 100)}%`, det.bbox.x_min + 4, det.bbox.y_min + 12);
        }
    });

    // Unmatched Camera Detections (Detections we couldn't match with radar)
    frame.unmatched_camera.forEach(det => {
        const boxW = det.bbox.x_max - det.bbox.x_min;
        const boxH = det.bbox.y_max - det.bbox.y_min;
        
        ctx.strokeStyle = 'rgba(224, 64, 251, 0.85)'; // pink/magenta border
        ctx.lineWidth = 2;
        ctx.strokeRect(det.bbox.x_min, det.bbox.y_min, boxW, boxH);
        
        // Draw vector wireframe silhouette inside box
        drawWireframeSilhouette(ctx, det.bbox.x_min, det.bbox.y_min, boxW, boxH, det.class, 'rgba(224, 64, 251, 0.85)');
        
        // Draw tag
        ctx.fillStyle = 'rgba(224, 64, 251, 0.85)';
        ctx.fillRect(det.bbox.x_min, det.bbox.y_min - 16, 120, 16);
        
        ctx.fillStyle = '#ffffff';
        ctx.font = 'bold 9px JetBrains Mono';
        ctx.fillText(`${det.class.toUpperCase()} ${Math.round(det.confidence * 100)}% [NO JOIN]`, det.bbox.x_min + 4, det.bbox.y_min - 4);
    });
    
    // Fused Objects (Joined camera and radar)
    frame.fused_objects.forEach(obj => {
        // Find matching camera box using cam_det_id
        const camDet = frame.camera_detections.find(c => c.id === obj.camera_det_id);
        if (!camDet) return;
        
        const bbox = camDet.bbox;
        const boxW = bbox.x_max - bbox.x_min;
        const boxH = bbox.y_max - bbox.y_min;
        
        // Determine color based on hazard alert level
        const isHazard = obj.tti > 0 && obj.tti < 5.0;
        const color = isHazard ? 'rgba(255, 23, 68, 0.9)' : 'rgba(0, 229, 255, 0.9)';
        
        // Fused style: glowing cyan bounding box
        ctx.strokeStyle = isHazard ? 'var(--color-red)' : 'var(--color-cyan)';
        ctx.lineWidth = 2;
        
        // Draw glowing borders
        ctx.shadowColor = isHazard ? 'var(--color-red)' : 'var(--color-cyan)';
        ctx.shadowBlur = 8;
        ctx.strokeRect(bbox.x_min, bbox.y_min, boxW, boxH);
        ctx.shadowBlur = 0; // reset shadow
        
        // Draw vector wireframe silhouette inside box
        drawWireframeSilhouette(ctx, bbox.x_min, bbox.y_min, boxW, boxH, obj.class, color);
        
        // Draw header badge
        ctx.fillStyle = isHazard ? 'var(--color-red)' : 'rgba(0, 229, 255, 0.8)';
        ctx.fillRect(bbox.x_min, bbox.y_min - 18, 150, 18);
        
        ctx.fillStyle = '#06080b';
        ctx.font = 'bold 9px JetBrains Mono';
        const label = `${obj.class.toUpperCase()} | R:${obj.range.toFixed(1)}m | V:${obj.velocity.toFixed(1)}m/s`;
        ctx.fillText(label, bbox.x_min + 4, bbox.y_min - 5);
        
        // If TTI is warning hazard (TTI > 0 and TTI < 4.0 seconds)
        if (isHazard) {
            ctx.strokeStyle = 'var(--color-red)';
            ctx.lineWidth = 2;
            // Draw a flashing border
            if (Math.floor(Date.now() / 250) % 2 === 0) {
                ctx.strokeRect(bbox.x_min - 4, bbox.y_min - 4, boxW + 8, boxH + 8);
                
                // Draw Warning text overlay
                ctx.fillStyle = 'var(--color-red)';
                ctx.fillRect(bbox.x_min, bbox.y_max, 100, 16);
                ctx.fillStyle = '#ffffff';
                ctx.fillText(`TTI: ${obj.tti.toFixed(1)}s CRITICAL`, bbox.x_min + 4, bbox.y_max + 12);
            }
        }
    });

    // 3. Draw Weather Filters / OCClUSIONS
    if (frame.enable_clahe) {
        // Draw a light neon green border indicator on the canvas
        ctx.strokeStyle = 'rgba(0, 230, 118, 0.4)';
        ctx.lineWidth = 2;
        ctx.strokeRect(0, 0, w, h);
        
        ctx.fillStyle = 'rgba(0, 230, 118, 0.9)';
        ctx.font = 'bold 9px JetBrains Mono';
        ctx.fillText("[CLAHE ENHANCED FEED]", 20, 25);
    }

    if (frame.weather === "RAIN") {
        // Draw random streaks of rain (fainter under CLAHE)
        const rainAlpha = frame.enable_clahe ? 0.15 : 0.4;
        ctx.strokeStyle = `rgba(174, 219, 255, ${rainAlpha})`;
        ctx.lineWidth = frame.enable_clahe ? 0.8 : 1.5;
        for (let i = 0; i < 40; i++) {
            const rx = Math.random() * w;
            const ry = Math.random() * h;
            const rlen = Math.random() * 25 + 10;
            ctx.beginPath();
            ctx.moveTo(rx, ry);
            ctx.lineTo(rx - 3, ry + rlen);
            ctx.stroke();
        }
        
        // Draw water droplets on the camera glass (drawn slightly fainter under CLAHE)
        const dropAlpha1 = frame.enable_clahe ? 0.05 : 0.15;
        const dropAlpha2 = frame.enable_clahe ? 0.08 : 0.25;
        ctx.fillStyle = `rgba(255, 255, 255, ${dropAlpha1})`;
        ctx.strokeStyle = `rgba(255, 255, 255, ${dropAlpha2})`;
        ctx.lineWidth = 1;
        for (let i = 0; i < 6; i++) {
            const spotX = (i * 123 + 45) % w;
            const spotY = (i * 265 + 87) % h;
            ctx.beginPath();
            ctx.arc(spotX, spotY, 8 + (i % 4), 0, Math.PI * 2);
            ctx.fill();
            ctx.stroke();
        }
    } else if (frame.weather === "FOG") {
        // Draw white hazy sheets (fog density is cut down significantly under CLAHE)
        const fogAlpha1 = frame.enable_clahe ? 0.35 : 0.92;
        const fogAlpha2 = frame.enable_clahe ? 0.20 : 0.60;
        const fogAlpha3 = frame.enable_clahe ? 0.08 : 0.25;
        
        const grad = ctx.createLinearGradient(0, h * 0.4, 0, h);
        grad.addColorStop(0, `rgba(210, 220, 230, ${fogAlpha1})`);
        grad.addColorStop(0.3, `rgba(210, 220, 230, ${fogAlpha2})`);
        grad.addColorStop(1, `rgba(210, 220, 230, ${fogAlpha3})`);
        
        ctx.fillStyle = grad;
        ctx.fillRect(0, h * 0.4, w, h * 0.6);
        
        // Draw fog particles (fainter under CLAHE)
        const particleAlpha = frame.enable_clahe ? 0.03 : 0.08;
        ctx.fillStyle = `rgba(255, 255, 255, ${particleAlpha})`;
        for (let i = 0; i < 8; i++) {
            const fx = (i * 190) % w;
            const fy = (i * 70 + h*0.45) % h;
            ctx.beginPath();
            ctx.arc(fx, fy, 40 + (i * 10), 0, Math.PI * 2);
            ctx.fill();
        }
    } else if (frame.weather === "DIRTY_LENS") {
        // Draw mud/grease smudges blocking left side of screen
        const mudGrad = ctx.createRadialGradient(80, 200, 20, 100, 220, 150);
        mudGrad.addColorStop(0, 'rgba(25, 20, 15, 0.95)'); // solid dark brown mud
        mudGrad.addColorStop(0.3, 'rgba(40, 30, 20, 0.8)');
        mudGrad.addColorStop(0.7, 'rgba(40, 30, 20, 0.35)');
        mudGrad.addColorStop(1, 'rgba(40, 30, 20, 0.0)');
        
        ctx.fillStyle = mudGrad;
        ctx.beginPath();
        ctx.arc(100, 220, 160, 0, Math.PI * 2);
        ctx.fill();
        
        // Add random splash texture spots
        ctx.fillStyle = 'rgba(20, 15, 10, 0.9)';
        for (let i = 0; i < 5; i++) {
            const sx = 30 + i * 25 + Math.random()*15;
            const sy = 120 + i * 40 + Math.random()*20;
            const srad = 8 + Math.random()*12;
            ctx.beginPath();
            ctx.arc(sx, sy, srad, 0, Math.PI * 2);
            ctx.fill();
        }
        
        ctx.fillStyle = 'rgba(255, 23, 68, 0.6)';
        ctx.font = 'bold 11px JetBrains Mono';
        ctx.fillText("LENS BLOCKED (LEFT SECTOR)", 20, 30);
    }
}

// Render Sonar-like radar sweep map
function renderRadarView(frame) {
    const canvas = document.getElementById('radar-canvas');
    const ctx = canvas.getContext('2d');
    const w = canvas.width;
    const h = canvas.height;
    
    // Clear canvas
    ctx.fillStyle = '#030508';
    ctx.fillRect(0, 0, w, h);
    
    const cx = w / 2; // center x (radar node at bottom center)
    const cy = h - 40; // center y
    const maxRadarRangeM = 120; // meters
    const pixelsPerMeter = 360 / maxRadarRangeM; // map max range to 360 pixels
    
    // 1. Draw polar grids (concentric circles representing distance)
    ctx.strokeStyle = 'rgba(0, 229, 255, 0.06)';
    ctx.lineWidth = 1;
    
    const distanceMarkers = [30, 60, 90, 120];
    distanceMarkers.forEach(m => {
        const radius = m * pixelsPerMeter;
        ctx.beginPath();
        ctx.arc(cx, cy, radius, Math.PI, Math.PI * 2);
        ctx.stroke();
        
        // Distance label
        ctx.fillStyle = 'rgba(139, 155, 180, 0.4)';
        ctx.font = '8px JetBrains Mono';
        ctx.fillText(`${m}m`, cx + radius + 3, cy - 2);
        ctx.fillText(`${m}m`, cx - radius - 20, cy - 2);
    });
    
    // 2. Draw Angular indicators (-60, -30, 0, 30, 60 degrees)
    const angles = [-60, -30, 0, 30, 60];
    angles.forEach(deg => {
        const rad = Math.radians(deg - 90); // 0 deg is straight up (-90 in canvas angles)
        const rx = cx + 380 * Math.cos(rad);
        const ry = cy + 380 * Math.sin(rad);
        
        ctx.strokeStyle = deg === 0 ? 'rgba(0, 229, 255, 0.15)' : 'rgba(0, 229, 255, 0.05)';
        ctx.lineWidth = deg === 0 ? 1.5 : 1;
        ctx.beginPath();
        ctx.moveTo(cx, cy);
        ctx.lineTo(rx, ry);
        ctx.stroke();
        
        // Label degree angle
        ctx.fillStyle = 'rgba(139, 155, 180, 0.4)';
        ctx.font = '8px JetBrains Mono';
        ctx.fillText(`${deg}°`, rx - 10, ry + (deg >= 0 ? 10 : -3));
    });
    
    // 3. Draw Radar Node representation
    ctx.fillStyle = 'var(--color-cyan)';
    ctx.beginPath();
    ctx.arc(cx, cy, 6, 0, Math.PI * 2);
    ctx.fill();
    ctx.strokeStyle = 'rgba(0, 229, 255, 0.4)';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.arc(cx, cy, 14, 0, Math.PI * 2);
    ctx.stroke();
    
    // 4. Draw Sonar Sweeper Line (animations)
    ctx.save();
    sonarSweepAngle = (sonarSweepAngle + 0.035) % (Math.PI);
    // Draw sweep sector gradient
    const sweepGrad = ctx.createRadialGradient(cx, cy, 0, cx, cy, 380);
    // Sweep line direction moves back and forth or 180 degrees
    // Radar fov is 120 (-60 to +60 degrees, which is 5*pi/6 to pi/6 in canvas coordinates)
    // Let's restrict sweep to actual radar FOV
    const sweepRad = Math.PI + (sonarSweepAngle);
    
    ctx.strokeStyle = 'rgba(0, 229, 255, 0.25)';
    ctx.lineWidth = 2.5;
    ctx.beginPath();
    ctx.moveTo(cx, cy);
    ctx.lineTo(cx + 380 * Math.cos(sweepRad), cy + 380 * Math.sin(sweepRad));
    ctx.stroke();
    ctx.restore();
    
    // 5. Draw Objects on Radar
    
    // Unmatched Radar Detections (including Clutter)
    frame.radar_detections.forEach(det => {
        const radAz = Math.radians(det.azimuth - 90);
        const radX = cx + (det.range * pixelsPerMeter) * Math.cos(radAz);
        const radY = cy + (det.range * pixelsPerMeter) * Math.sin(radAz);
        
        if (det.is_clutter) {
            // Draw clutter: small faint green crosshairs that decay
            ctx.strokeStyle = 'rgba(0, 230, 118, 0.2)';
            ctx.lineWidth = 1;
            ctx.beginPath();
            ctx.moveTo(radX - 4, radY); ctx.lineTo(radX + 4, radY);
            ctx.moveTo(radX, radY - 4); ctx.lineTo(radX, radY + 4);
            ctx.stroke();
        } else {
            // Real target not matched to camera: grey ring
            // This represents a target the camera missed (drift/fog/occluded lens!)
            const isUnmatched = frame.unmatched_radar.some(u => u.id === det.id);
            if (isUnmatched) {
                ctx.fillStyle = 'rgba(139, 155, 180, 0.7)';
                ctx.beginPath();
                ctx.arc(radX, radY, 4, 0, Math.PI * 2);
                ctx.fill();
                
                ctx.strokeStyle = 'rgba(255, 255, 255, 0.2)';
                ctx.strokeRect(radX - 7, radY - 7, 14, 14);
                
                // Add tag "UNC VERIFIED"
                ctx.fillStyle = 'rgba(139, 155, 180, 0.4)';
                ctx.font = '8px JetBrains Mono';
                ctx.fillText(`UNC: R:${det.range}m`, radX + 8, radY + 3);
            }
        }
    });
    
    // Unmatched Camera Detections: projected position as triangle
    frame.unmatched_camera.forEach(cam => {
        // Project camera bbox coordinates back to radar space
        // Estimating coordinates
        const x_center = (cam.bbox.x_min + cam.bbox.x_max) / 2.0;
        const y_center = (cam.bbox.y_min + cam.bbox.y_max) / 2.0;
        const x_norm = x_center / 640;
        const y_norm = y_center / 480;
        const y_est = 15.0 / Math.max(0.01, y_norm - 0.4);
        const az_est = (x_norm - 0.5) * Math.radians(90.0);
        
        const camX = cx + (y_est * pixelsPerMeter) * Math.sin(az_est);
        const camY = cy - (y_est * pixelsPerMeter) * Math.cos(az_est);
        
        ctx.strokeStyle = 'rgba(224, 64, 251, 0.8)';
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        // Draw small hollow triangle
        ctx.moveTo(camX, camY - 5);
        ctx.lineTo(camX - 4, camY + 3);
        ctx.lineTo(camX + 4, camY + 3);
        ctx.closePath();
        ctx.stroke();
    });
    
    // Fused / Joined Detections: Neon Cyan Dot + glowing crosshair
    frame.fused_objects.forEach(obj => {
        const radAz = Math.radians(obj.azimuth - 90);
        const rx = cx + (obj.range * pixelsPerMeter) * Math.cos(radAz);
        const ry = cy + (obj.range * pixelsPerMeter) * Math.sin(radAz);
        
        ctx.shadowColor = 'var(--color-cyan)';
        ctx.shadowBlur = 8;
        
        ctx.fillStyle = 'var(--color-cyan)';
        ctx.beginPath();
        ctx.arc(rx, ry, 6, 0, Math.PI * 2);
        ctx.fill();
        ctx.shadowBlur = 0; // reset glow
        
        // Draw outer ring
        ctx.strokeStyle = 'rgba(0, 229, 255, 0.4)';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.arc(rx, ry, 12, 0, Math.PI * 2);
        ctx.stroke();
        
        // Draw velocity direction indicator vector
        // Radar gives velocity as radial, so it's a vector pointing towards (0,0) or away
        // If velocity < 0, it is moving towards the radar node
        const velMag = obj.velocity;
        ctx.strokeStyle = 'var(--color-cyan)';
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.moveTo(rx, ry);
        // Draw vector along line of sight, length proportional to velocity
        const dx = Math.cos(radAz) * velMag * 1.5;
        const dy = Math.sin(radAz) * velMag * 1.5;
        ctx.lineTo(rx + dx, ry + dy);
        ctx.stroke();
        
        // Label fused target
        ctx.fillStyle = 'var(--text-primary)';
        ctx.font = 'bold 9px Outfit';
        ctx.fillText(obj.class.toUpperCase(), rx + 14, ry - 4);
        ctx.fillStyle = 'var(--color-cyan)';
        ctx.font = '8px JetBrains Mono';
        ctx.fillText(`${obj.range.toFixed(1)}m`, rx + 14, ry + 6);
        
        // Hazard indicators: Wildlife with TTI < 4.0 seconds (critical alert)
        if (obj.tti > 0 && obj.tti < 5.0) {
            // Draw a flashing neon red hazard bounding box around target in sonar
            ctx.strokeStyle = 'var(--color-red)';
            ctx.lineWidth = 2;
            
            // Flashing logic
            if (Math.floor(Date.now() / 200) % 2 === 0) {
                ctx.strokeRect(rx - 10, ry - 10, 20, 20);
                
                // Draw line to radar center showing collision vector
                ctx.strokeStyle = 'rgba(255, 23, 68, 0.4)';
                ctx.lineWidth = 1;
                ctx.setLineDash([4, 4]);
                ctx.beginPath();
                ctx.moveTo(rx, ry);
                ctx.lineTo(cx, cy);
                ctx.stroke();
                ctx.setLineDash([]);
            }
        }
    });
    
    // 6. Draw Ground Truth Coordinates (thin green markers for debugging/verification)
    frame.ground_truth.forEach(gt => {
        // Find if this ground truth is spawned
        // gt coordinates: gt.x, gt.y (x lateral, y along road)
        // Convert to radar representation
        const gt_range = Math.sqrt(gt.x**2 + gt.y**2);
        const gt_azimuth = Math.degrees(Math.atan2(gt.x, gt.y));
        
        const gtAzRad = Math.radians(gt_azimuth - 90);
        const gtx = cx + (gt_range * pixelsPerMeter) * Math.cos(gtAzRad);
        const gty = cy + (gt_range * pixelsPerMeter) * Math.sin(gtAzRad);
        
        // Draw tiny light green cross '+'
        ctx.strokeStyle = 'rgba(0, 230, 118, 0.4)';
        ctx.lineWidth = 0.8;
        ctx.beginPath();
        ctx.moveTo(gtx - 4, gty); ctx.lineTo(gtx + 4, gty);
        ctx.moveTo(gtx, gty - 4); ctx.lineTo(gtx, gty + 4);
        ctx.stroke();
    });
}

// Render statistical diagnostic charts
function renderDriftCharts(frame) {
    // 1. Render Histogram Canvas
    renderHistogram(frame);
    
    // 2. Render History Time Series Canvas
    renderHistoryChart(frame);
}

function renderHistogram(frame) {
    const canvas = document.getElementById('confidence-chart');
    const ctx = canvas.getContext('2d');
    const w = canvas.width;
    const h = canvas.height;
    
    ctx.fillStyle = '#040608';
    ctx.fillRect(0, 0, w, h);
    
    // Draw grid lines
    ctx.strokeStyle = 'rgba(255, 255, 255, 0.03)';
    ctx.lineWidth = 1;
    for (let x = 40; x < w; x += 80) {
        ctx.beginPath();
        ctx.moveTo(x, 0);
        ctx.lineTo(x, h - 20);
        ctx.stroke();
    }
    
    // Bottom axis line
    ctx.strokeStyle = 'rgba(255,255,255,0.1)';
    ctx.beginPath();
    ctx.moveTo(20, h - 20);
    ctx.lineTo(w - 20, h - 20);
    ctx.stroke();
    
    // Compute histograms
    // We want to show a pre-computed baseline curve vs a rolling confidence curve
    // Baseline: mostly clustered near 0.90 - 0.98
    // Current rolling confidences: frame.camera_detections confidences + historic rolling
    
    // Let's draw the Baseline distribution (N(0.94, 0.03)) as a smooth filled teal curve
    // We can simulate its distribution curve analytically for rendering
    ctx.fillStyle = 'rgba(0, 230, 118, 0.08)';
    ctx.strokeStyle = 'rgba(0, 230, 118, 0.4)';
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(20, h - 20);
    
    const step = (w - 40) / 40;
    for (let i = 0; i <= 40; i++) {
        // Map i to confidence score [0.4, 1.0]
        const score = 0.4 + (i / 40) * 0.6;
        // Normal PDF equation for baseline
        const mu = 0.94;
        const sigma = 0.05;
        const yVal = (1 / (sigma * Math.sqrt(2 * Math.PI))) * Math.exp(-0.5 * Math.pow((score - mu) / sigma, 2));
        
        // Scale to canvas coordinates
        const cx = 20 + i * step;
        const cy = h - 20 - (yVal * 4.5);
        ctx.lineTo(cx, cy);
    }
    ctx.lineTo(w - 20, h - 20);
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
    
    // Draw Current distribution
    // If the system has accumulated confidence values
    const dm = frame.drift_metrics;
    
    ctx.fillStyle = 'rgba(255, 145, 0, 0.04)';
    ctx.strokeStyle = 'var(--color-amber)';
    ctx.lineWidth = 1.5;
    ctx.setLineDash([2, 2]);
    ctx.beginPath();
    ctx.moveTo(20, h - 20);
    
    // Simulate current distribution curve based on weather drift results
    const cur_mu = dm.mean_confidence;
    // Standard deviation increases as drift occurs
    const cur_sigma = frame.weather === "CLEAR" ? 0.05 : (frame.weather === "RAIN" ? 0.09 : 0.12);
    
    // If there is extreme silence/no camera detections, draw a flat line or shift far left
    const hasDetections = dm.sample_count > 0;
    
    for (let i = 0; i <= 40; i++) {
        const score = 0.4 + (i / 40) * 0.6;
        let yVal = 0;
        
        if (hasDetections) {
            // Draw bell curve centered on current mean
            yVal = (1 / (cur_sigma * Math.sqrt(2 * Math.PI))) * Math.exp(-0.5 * Math.pow((score - cur_mu) / cur_sigma, 2));
        } else {
            // Draw a flat baseline zero line
            yVal = 0.05;
        }
        
        const cx = 20 + i * step;
        const cy = h - 20 - (yVal * 4.5);
        ctx.lineTo(cx, cy);
    }
    ctx.lineTo(w - 20, h - 20);
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
    ctx.setLineDash([]); // reset dash
    
    // Draw Labels & Indicators
    ctx.fillStyle = 'var(--text-secondary)';
    ctx.font = '8px JetBrains Mono';
    ctx.fillText("0.40", 20, h - 8);
    ctx.fillText("0.70", (w / 2) - 10, h - 8);
    ctx.fillText("1.00", w - 40, h - 8);
    
    // Print KS statistic
    ctx.fillStyle = dm.drift_detected ? 'var(--color-red)' : 'var(--color-cyan)';
    ctx.font = 'bold 9px JetBrains Mono';
    ctx.fillText(`KS Stat D: ${dm.ks_statistic.toFixed(3)}`, 25, 18);
    ctx.fillText(`p-val: ${dm.p_value.toFixed(4)}`, 140, 18);
    ctx.fillText(`Mean Conf: ${dm.mean_confidence.toFixed(3)}`, 245, 18);
}

function renderHistoryChart(frame) {
    const canvas = document.getElementById('history-chart');
    const ctx = canvas.getContext('2d');
    const w = canvas.width;
    const h = canvas.height;
    
    ctx.fillStyle = '#040608';
    ctx.fillRect(0, 0, w, h);
    
    // Draw grid
    ctx.strokeStyle = 'rgba(255,255,255,0.02)';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(20, h - 20);
    ctx.lineTo(w - 20, h - 20);
    // Draw threshold grid line (y = 0.32 drift threshold)
    // Drift threshold 0.32 corresponds to: h - 20 - (0.32 * scale)
    const chartHeight = h - 35;
    const thresholdY = h - 20 - (0.32 * chartHeight);
    
    ctx.strokeStyle = 'rgba(255, 23, 68, 0.25)';
    ctx.setLineDash([4, 4]);
    ctx.beginPath();
    ctx.moveTo(20, thresholdY);
    ctx.lineTo(w - 20, thresholdY);
    ctx.stroke();
    ctx.setLineDash([]);
    
    ctx.fillStyle = 'rgba(255, 23, 68, 0.4)';
    ctx.font = '7px JetBrains Mono';
    ctx.fillText("DRIFT THRESHOLD (0.32)", w - 110, thresholdY - 4);
    
    if (recentTelemetryHistory.length < 2) {
        ctx.fillStyle = 'var(--text-muted)';
        ctx.font = '9px Outfit';
        ctx.fillText("Gathering timeline metrics...", w/2 - 60, h/2);
        return;
    }
    
    // Plot lines
    const startX = 20;
    const endX = w - 20;
    const stepX = (endX - startX) / 49; // accommodate 50 points
    
    // Draw K-S Statistic line (Red)
    ctx.strokeStyle = 'var(--color-red)';
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    recentTelemetryHistory.forEach((pt, idx) => {
        const rx = startX + idx * stepX;
        const ry = h - 20 - (pt.ks * chartHeight);
        if (idx === 0) ctx.moveTo(rx, ry);
        else ctx.lineTo(rx, ry);
    });
    ctx.stroke();
    
    // Draw Sensor Agreement ratio line (Cyan)
    ctx.strokeStyle = 'var(--color-cyan)';
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    recentTelemetryHistory.forEach((pt, idx) => {
        const rx = startX + idx * stepX;
        const ry = h - 20 - (pt.agree * chartHeight);
        if (idx === 0) ctx.moveTo(rx, ry);
        else ctx.lineTo(rx, ry);
    });
    ctx.stroke();
    
    // Draw Legend
    ctx.fillStyle = 'var(--text-muted)';
    ctx.font = '8px JetBrains Mono';
    
    ctx.fillStyle = 'var(--color-red)';
    ctx.fillRect(25, h - 8, 8, 4);
    ctx.fillStyle = 'var(--text-secondary)';
    ctx.fillText("KS Drift Score", 37, h - 5);
    
    ctx.fillStyle = 'var(--color-cyan)';
    ctx.fillRect(135, h - 8, 8, 4);
    ctx.fillStyle = 'var(--text-secondary)';
    ctx.fillText("Sensor Agreement Ratio", 147, h - 5);
}

// Math Helpers
Math.radians = function(degrees) {
    return degrees * Math.PI / 180;
};

Math.degrees = function(radians) {
    return radians * 180 / Math.PI;
};

// Target tracking wireframe overlays for wildlife and vehicles
function drawWireframeSilhouette(ctx, x, y, w, h, type, color) {
    ctx.save();
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.5;
    
    // Translucent filled background inside silhouette
    const rgbaColor = color.includes('rgba') 
        ? color.replace(/[\d\.]+\)$/, '0.06)') 
        : 'rgba(0, 229, 255, 0.05)';
    ctx.fillStyle = rgbaColor;
    
    if (type === "deer" || type === "elk" || type === "bear" || type === "coyote") {
        // Draw forest emerald/amber radar scan line inside bounding box
        ctx.fillStyle = 'rgba(0, 230, 118, 0.04)';
    }

    if (type === "deer" || type === "elk") {
        // Slender vector deer wireframe
        ctx.beginPath();
        const chestX = x + w * 0.52;
        const chestY = y + h * 0.52;
        const rumpX = x + w * 0.28;
        const rumpY = y + h * 0.58;
        const headX = x + w * 0.70;
        const headY = y + h * 0.24;
        
        // Torso & Back
        ctx.moveTo(chestX, chestY);
        ctx.lineTo(rumpX, rumpY);
        ctx.lineTo(rumpX, rumpY + h * 0.22); // Rear leg 1
        ctx.moveTo(rumpX - 4, rumpY + 4);
        ctx.lineTo(rumpX - 3, rumpY + h * 0.24); // Rear leg 2
        
        ctx.moveTo(chestX, chestY);
        ctx.lineTo(chestX, chestY + h * 0.24); // Front leg 1
        ctx.moveTo(chestX + 4, chestY + 2);
        ctx.lineTo(chestX + 5, chestY + h * 0.26); // Front leg 2
        
        // Neck & Snout
        ctx.moveTo(chestX, chestY);
        ctx.lineTo(headX - 6, headY + 12);
        ctx.lineTo(headX, headY);
        ctx.lineTo(headX - 10, headY + 4);
        ctx.closePath();
        
        // Antlers
        ctx.moveTo(headX - 2, headY - 2);
        ctx.lineTo(headX - 8, headY - 14);
        ctx.lineTo(headX - 14, headY - 16);
        ctx.moveTo(headX - 5, headY - 8);
        ctx.lineTo(headX - 2, headY - 16);
        
        ctx.moveTo(headX + 2, headY - 2);
        ctx.lineTo(headX + 6, headY - 15);
        ctx.lineTo(headX + 10, headY - 18);
        ctx.moveTo(headX + 4, headY - 8);
        ctx.lineTo(headX + 8, headY - 15);
        
        ctx.stroke();
        ctx.fill();
    } else if (type === "bear") {
        // Heavy, bulky vector bear wireframe
        ctx.beginPath();
        const chestX = x + w * 0.55;
        const chestY = y + h * 0.55;
        const rumpX = x + w * 0.28;
        const rumpY = y + h * 0.58;
        const headX = x + w * 0.74;
        const headY = y + h * 0.44;
        
        ctx.moveTo(rumpX, rumpY);
        ctx.quadraticCurveTo(x + w * 0.44, y + h * 0.42, chestX, chestY);
        ctx.lineTo(headX, headY);
        ctx.lineTo(headX - 4, headY + 12);
        ctx.lineTo(chestX, chestY + h * 0.15);
        ctx.lineTo(rumpX, rumpY + h * 0.1);
        ctx.closePath();
        
        // Heavy pillars (legs)
        ctx.moveTo(chestX - 6, chestY + 10);
        ctx.lineTo(chestX - 6, y + h * 0.88);
        ctx.moveTo(chestX + 8, chestY + 10);
        ctx.lineTo(chestX + 8, y + h * 0.88);
        
        ctx.moveTo(rumpX - 4, rumpY + 8);
        ctx.lineTo(rumpX - 4, y + h * 0.88);
        ctx.moveTo(rumpX + 8, rumpY + 8);
        ctx.lineTo(rumpX + 8, y + h * 0.88);
        
        ctx.stroke();
        ctx.fill();
    } else if (type === "coyote" || type === "wolf" || type === "coyote") {
        // Medium vector canine wireframe
        ctx.beginPath();
        const chestX = x + w * 0.52;
        const chestY = y + h * 0.58;
        const rumpX = x + w * 0.32;
        const rumpY = y + h * 0.60;
        const headX = x + w * 0.72;
        const headY = y + h * 0.38;
        
        ctx.moveTo(chestX, chestY);
        ctx.lineTo(rumpX, rumpY);
        ctx.lineTo(headX - 6, headY + 12);
        ctx.lineTo(chestX, chestY + 5);
        
        ctx.moveTo(chestX, chestY);
        ctx.lineTo(headX, headY);
        ctx.lineTo(headX - 8, headY - 6);
        ctx.lineTo(chestX - 4, chestY);
        
        ctx.moveTo(rumpX, rumpY);
        ctx.lineTo(rumpX - 10, rumpY + h * 0.15); // Tail
        
        ctx.moveTo(chestX, chestY);
        ctx.lineTo(chestX, y + h * 0.88);
        ctx.moveTo(rumpX, rumpY);
        ctx.lineTo(rumpX, y + h * 0.88);
        
        ctx.stroke();
        ctx.fill();
    } else if (type === "vehicle") {
        // Vector wireframe of a car
        ctx.beginPath();
        ctx.moveTo(x + w * 0.1, y + h * 0.75);
        ctx.lineTo(x + w * 0.9, y + h * 0.75);
        ctx.lineTo(x + w * 0.88, y + h * 0.52);
        ctx.lineTo(x + w * 0.68, y + h * 0.52);
        ctx.lineTo(x + w * 0.58, y + h * 0.34);
        ctx.lineTo(x + w * 0.28, y + h * 0.34);
        ctx.lineTo(x + w * 0.18, y + h * 0.52);
        ctx.lineTo(x + w * 0.12, y + h * 0.52);
        ctx.closePath();
        
        ctx.moveTo(x + w * 0.28, y + h * 0.75);
        ctx.arc(x + w * 0.28, y + h * 0.75, w * 0.08, 0, Math.PI * 2);
        ctx.moveTo(x + w * 0.72, y + h * 0.75);
        ctx.arc(x + w * 0.72, y + h * 0.75, w * 0.08, 0, Math.PI * 2);
        
        ctx.stroke();
        ctx.fill();
    }
    
    ctx.restore();
}

// Swaying pine tree vectors for wildlife highway environment background
function drawSwayingPine(ctx, x, y, size, sway) {
    ctx.save();
    
    // Trunk
    ctx.fillStyle = '#1c120c'; // dark brown trunk
    ctx.fillRect(x - size * 0.08, y, size * 0.16, size * 0.5);
    
    // Pine layers (dark forest green)
    ctx.fillStyle = '#041c10';
    ctx.strokeStyle = '#020b06';
    ctx.lineWidth = 1;
    
    // Bottom branch triangle
    ctx.beginPath();
    ctx.moveTo(x - size * 0.7, y + size * 0.1);
    ctx.lineTo(x + size * 0.7, y + size * 0.1);
    ctx.lineTo(x + sway, y - size * 0.5);
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
    
    // Middle branch triangle
    ctx.fillStyle = '#052414';
    ctx.beginPath();
    ctx.moveTo(x - size * 0.55, y - size * 0.3);
    ctx.lineTo(x + size * 0.55, y - size * 0.3);
    ctx.lineTo(x + sway * 1.3, y - size * 0.9);
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
    
    // Top branch triangle
    ctx.fillStyle = '#062d19';
    ctx.beginPath();
    ctx.moveTo(x - size * 0.35, y - size * 0.7);
    ctx.lineTo(x + size * 0.35, y - size * 0.7);
    ctx.lineTo(x + sway * 1.6, y - size * 1.4);
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
    
    ctx.restore();
}

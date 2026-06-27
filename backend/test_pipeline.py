import unittest
import time
import math
from backend.pipeline import SpatialTemporalJoiner, EdgeDriftDetector, FallbackController

class TestApexStreamPipeline(unittest.TestCase):
    def setUp(self):
        # Initialize pipeline elements with tight windows for deterministic testing
        self.joiner = SpatialTemporalJoiner(temporal_threshold_ms=100.0, spatial_distance_threshold_m=5.0)
        self.detector = EdgeDriftDetector(window_size=20)
        self.controller = FallbackController()

    def test_spatial_temporal_join_success(self):
        # Create a camera detection and a radar detection matching in space and time
        # Camera detection is at the center of the screen
        # Which projects to x=0.0, y=25.0
        # Formula: y_est = 15.0 / (y_norm - 0.4). With y_norm=1.0, y_est = 15.0 / 0.6 = 25.0m
        # x_norm = 0.5 (center), so x_est = 0.0m
        cam_dets = [{
            "id": "cam_target_1",
            "class": "deer",
            "confidence": 0.95,
            "bbox": {
                "x_min": 300.0, # width = 640, center is 320
                "y_min": 460.0, # height = 480, center is 480 (bottom center)
                "x_max": 340.0,
                "y_max": 500.0
            },
            "timestamp": 1000.0
        }]
        
        # Radar detection: range=25.0, azimuth=0.0 (straight ahead) -> projects to x=0.0, y=25.0
        radar_dets = [{
            "id": "rad_target_1",
            "range": 25.0,
            "azimuth": 0.0,
            "velocity": -2.0,
            "timestamp": 1000.02 # 20ms delta (<100ms threshold)
        }]
        
        fused, unmatched_cam, unmatched_rad = self.joiner.join(cam_dets, radar_dets)
        
        self.assertEqual(len(fused), 1)
        self.assertEqual(len(unmatched_cam), 0)
        self.assertEqual(len(unmatched_rad), 0)
        self.assertEqual(fused[0]["class"], "deer")
        self.assertEqual(fused[0]["range"], 25.0)
        self.assertEqual(fused[0]["velocity"], -2.0)
        self.assertGreater(fused[0]["tti"], 0.0) # TTI should be computed since velocity is negative

    def test_spatial_temporal_join_spatial_miss(self):
        # Camera is center-aligned -> projects to x=0.0, y=25.0
        cam_dets = [{
            "id": "cam_target_1",
            "class": "deer",
            "confidence": 0.95,
            "bbox": {
                "x_min": 300.0,
                "y_min": 460.0,
                "x_max": 340.0,
                "y_max": 500.0
            },
            "timestamp": 1000.0
        }]
        
        # Radar target is at range=45.0m (distance gap is 20m > 5.0m threshold)
        radar_dets = [{
            "id": "rad_target_1",
            "range": 45.0,
            "azimuth": 0.0,
            "velocity": -2.0,
            "timestamp": 1000.02
        }]
        
        fused, unmatched_cam, unmatched_rad = self.joiner.join(cam_dets, radar_dets)
        
        self.assertEqual(len(fused), 0)
        self.assertEqual(len(unmatched_cam), 1)
        self.assertEqual(len(unmatched_rad), 1)

    def test_spatial_temporal_join_temporal_miss(self):
        # Camera and radar align spatially, but timestamp diff is 150ms (> 100ms threshold)
        cam_dets = [{
            "id": "cam_target_1",
            "class": "deer",
            "confidence": 0.95,
            "bbox": {
                "x_min": 300.0,
                "y_min": 460.0,
                "x_max": 340.0,
                "y_max": 500.0
            },
            "timestamp": 1000.0
        }]
        
        radar_dets = [{
            "id": "rad_target_1",
            "range": 25.0,
            "azimuth": 0.0,
            "velocity": -2.0,
            "timestamp": 1000.15
        }]
        
        fused, unmatched_cam, unmatched_rad = self.joiner.join(cam_dets, radar_dets)
        
        self.assertEqual(len(fused), 0)
        self.assertEqual(len(unmatched_cam), 1)
        self.assertEqual(len(unmatched_rad), 1)

    def test_drift_detection_clear_weather(self):
        # Feed high confidence scores mimicking clear weather
        # Baseline is ~0.94. Let's feed scores from 0.90 to 0.96
        for _ in range(30):
            self.detector.add_confidence_scores([0.92, 0.95, 0.94])
            
        results = self.detector.detect_drift()
        
        # Under clear weather, K-S test shouldn't report drift, p-value should be high, D-stat should be low
        self.assertFalse(results["drift_detected"])
        self.assertLess(results["ks_statistic"], 0.32)

    def test_drift_detection_degraded_weather(self):
        # Feed lower confidence scores mimicking environmental drift (e.g. rain/fog, mean around 0.65)
        for _ in range(30):
            self.detector.add_confidence_scores([0.62, 0.68, 0.70, 0.65])
            
        results = self.detector.detect_drift()
        
        # Drift should be detected due to statistical shift in confidence scores
        self.assertTrue(results["drift_detected"])
        self.assertGreater(results["ks_statistic"], 0.32)
        self.assertLess(results["p_value"], 0.05)

    def test_drift_detection_sensor_discrepancy(self):
        # Simulate radar detecting objects but camera failing to join them
        # (Sensor Agreement Drop / Silence)
        # Feed 10 frames where radar sees 2 objects but camera sees/joins 0
        for _ in range(15):
            self.detector.add_fusion_metrics(radar_count=2, joined_count=0)
            
        results = self.detector.detect_drift()
        
        self.assertTrue(results["drift_detected"])
        self.assertEqual(results["drift_type"], "Sensor Agreement Drop")
        self.assertLess(results["sensor_agreement"], 0.45)

    def test_fallback_controller_transitions(self):
        # Initial state should be NORMAL
        self.assertEqual(self.controller.state, "NORMAL")
        
        # 1. Trigger drift -> State should go to FALLBACK_MODEL
        drift_results = {
            "drift_detected": True,
            "sensor_agreement": 0.8,
            "mean_confidence": 0.72,
            "ks_statistic": 0.45,
            "p_value": 0.001,
            "drift_type": "K-S Distribution Shift"
        }
        
        state, alert = self.controller.update_state(drift_results, weather="RAIN")
        self.assertEqual(state, "FALLBACK_MODEL")
        self.assertIsNotNone(alert)
        self.assertEqual(alert["severity"], "WARNING")
        
        # 2. Extreme drift / Lens occlusion -> State should go to ACTIVE_WARNING
        # We simulate a lens occlusion state (dirty lens) and low sensor agreement
        drift_results_blocked = {
            "drift_detected": True,
            "sensor_agreement": 0.1,
            "mean_confidence": 0.4,
            "ks_statistic": 0.75,
            "p_value": 0.0001,
            "drift_type": "Sensor Agreement Drop"
        }
        
        # Mocking last_state_change to bypass the 2-second transition safety check
        self.controller.last_state_change = time.time() - 3.0
        
        state, alert = self.controller.update_state(drift_results_blocked, weather="DIRTY_LENS")
        self.assertEqual(state, "ACTIVE_WARNING")
        self.assertIsNotNone(alert)
        self.assertEqual(alert["severity"], "HIGH")

if __name__ == '__main__':
    unittest.main()

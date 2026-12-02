"""Shared synthetic service catalog and topology used by every walkthrough."""

ENVIRONMENT_ID = "synthetic-production"

SERVICE_CATALOG: tuple[tuple[str, str], ...] = (
    ("edge-gateway", "Edge gateway"),
    ("checkout-api", "Checkout API"),
    ("inventory-service", "Inventory service"),
    ("payments-adapter", "Payments adapter"),
    ("payment-provider-sim", "Simulated payment provider"),
    ("profile-service", "Profile service"),
)

DEPENDENCIES: tuple[tuple[str, str], ...] = (
    ("edge-gateway", "checkout-api"),
    ("checkout-api", "inventory-service"),
    ("checkout-api", "payments-adapter"),
    ("payments-adapter", "payment-provider-sim"),
)

METRIC_UNITS: dict[str, str] = {
    "latency_ms": "ms",
    "error_rate": "ratio",
    "request_rate": "requests_per_second",
}

BASELINE_METRICS: dict[str, dict[str, float]] = {
    "edge-gateway": {"latency_ms": 18.0, "error_rate": 0.004, "request_rate": 115.0},
    "checkout-api": {"latency_ms": 48.0, "error_rate": 0.008, "request_rate": 95.0},
    "inventory-service": {"latency_ms": 31.0, "error_rate": 0.005, "request_rate": 66.0},
    "payments-adapter": {"latency_ms": 56.0, "error_rate": 0.007, "request_rate": 43.0},
    "payment-provider-sim": {"latency_ms": 74.0, "error_rate": 0.009, "request_rate": 39.0},
    "profile-service": {"latency_ms": 35.0, "error_rate": 0.003, "request_rate": 21.0},
}

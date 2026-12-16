import os

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "vehicles/+/position")
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
MQTT_USE_TLS = os.getenv("MQTT_USE_TLS", "false").lower() == "true"

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://vt_user:vt_password@timescaledb:5432/vehicle_tracker",
)

# How often (seconds) buffered readings get flushed to the database.
BATCH_FLUSH_INTERVAL = float(os.getenv("BATCH_FLUSH_INTERVAL", "2.0"))
BATCH_MAX_SIZE = int(os.getenv("BATCH_MAX_SIZE", "200"))
BUFFER_MAX = int(os.getenv("BUFFER_MAX", "50000"))
WS_SEND_TIMEOUT = float(os.getenv("WS_SEND_TIMEOUT", "2.0"))
RETENTION_INTERVAL_SECONDS = float(os.getenv("RETENTION_INTERVAL_SECONDS", "3600"))
RETENTION_HOURS = int(os.getenv("RETENTION_HOURS", "168"))
LATEST_MAX_AGE_SECONDS = int(os.getenv("LATEST_MAX_AGE_SECONDS", "300"))
CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "*").split(",")
    if origin.strip()
]

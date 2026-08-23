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

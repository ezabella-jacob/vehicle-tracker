import argparse
import csv
import json
import os
import ssl
import threading
import time
import uuid
from collections import deque

from common import add_log_argument, positive_int, positive_seconds, run_cli


def add_load_arguments(parser):
    parser.add_argument("--vehicles", type=positive_int, required=True)
    parser.add_argument("--rate", type=positive_seconds, required=True, help="Total readings per second")
    parser.add_argument("--duration", type=positive_seconds, required=True, help="Publishing window in seconds")
    add_log_argument(parser)


def _publish(client, mqtt, args, writer, first_send):
    topic = os.getenv("MQTT_TOPIC_TEMPLATE", "vehicles/{vehicle_id}/position")
    run_id = uuid.uuid4().hex
    pending = deque()
    sent = 0
    started = time.perf_counter()
    deadline = started + args.duration

    while True:
        scheduled = started + sent / args.rate
        delay = min(scheduled, deadline) - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        if scheduled >= deadline or time.perf_counter() >= deadline:
            break

        vehicle_id = f"bench_{sent % args.vehicles:04d}_{run_id}_{sent:08d}"
        payload = json.dumps({
            "vehicle_id": vehicle_id,
            "route_id": "bench",
            "latitude": 40.75,
            "longitude": -73.99,
            "speed": 10.0,
            "bearing": 90.0,
            "status": "IN_TRANSIT_TO",
        })
        publish_topic = topic.format(vehicle_id=vehicle_id)
        sent_ns = time.perf_counter_ns()
        message = client.publish(publish_topic, payload, qos=1)
        if message.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed: {mqtt.error_string(message.rc)}")
        writer.writerow((vehicle_id, sent_ns))
        sent += 1
        if first_send is not None and sent == 1:
            first_send.set()

        pending.append(message)
        while pending and pending[0].is_published():
            pending.popleft()
        if len(pending) >= 1000:
            _wait_for_publish(pending.popleft())

    elapsed = time.perf_counter() - started
    for message in pending:
        _wait_for_publish(message)
    if not sent:
        raise RuntimeError("No readings were published during the requested window")
    return {
        "Total sent": sent,
        "Actual send rate (readings/s)": f"{sent / elapsed:.2f}",
        "Send log": args.send_log,
    }


def _wait_for_publish(message):
    message.wait_for_publish(timeout=10)
    if not message.is_published():
        raise TimeoutError("MQTT publish acknowledgement timed out")


def run_load(args, first_send=None):
    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    connected = threading.Event()
    connection_result = []

    def on_connect(client, userdata, flags, reason_code, properties):
        connection_result.append(reason_code)
        connected.set()

    client.on_connect = on_connect
    username = os.getenv("MQTT_USERNAME")
    if username:
        client.username_pw_set(username, os.getenv("MQTT_PASSWORD"))
    if os.getenv("MQTT_USE_TLS", "false").lower() == "true":
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED)

    # Exclusive creation keeps a benchmark from overwriting another run's log.
    with args.send_log.open("x", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(("vehicle_id", "sent_ns"))
        client.connect_async(os.getenv("MQTT_HOST", "localhost"), int(os.getenv("MQTT_PORT", "1883")))
        client.loop_start()
        try:
            if not connected.wait(timeout=10):
                raise TimeoutError("MQTT broker did not acknowledge the connection within 10 seconds")
            if connection_result[0] != 0:
                raise RuntimeError(f"MQTT connection failed: {connection_result[0]}")
            return _publish(client, mqtt, args, writer, first_send)
        finally:
            client.disconnect()
            client.loop_stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish benchmark readings over MQTT.")
    add_load_arguments(parser)
    run_cli("MQTT LOAD", parser, run_load)

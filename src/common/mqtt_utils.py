"""Utilitas koneksi MQTT bersama untuk simulator, edge node, dan central server."""

import threading
import time
import paho.mqtt.client as mqtt


def connect_mqtt_with_retry(
    host: str,
    port: int,
    client_id: str,
    subscribe_topics: list[tuple[str, int]] | None = None,
    on_message=None,
    log_prefix: str = "[MQTT]",
) -> mqtt.Client:
    """Hubungkan client Paho-MQTT ke broker dengan retry dan auto-subscribe saat reconnect."""
    connected_event = threading.Event()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)

    def on_connect(cli, _userdata, _flags, reason_code, _properties):
        if str(reason_code) == "Success":
            if subscribe_topics:
                for topic, qos in subscribe_topics:
                    cli.subscribe(topic, qos=qos)
            connected_event.set()
        else:
            print(f"{log_prefix} Gagal konek ke broker: {reason_code}", flush=True)

    client.on_connect = on_connect
    if on_message is not None:
        client.on_message = on_message

    while True:
        try:
            client.connect(host, port, keepalive=30)
            client.loop_start()
            if connected_event.wait(timeout=5.0):
                return client
            client.loop_stop()
        except OSError as exc:
            print(f"{log_prefix} Menunggu broker MQTT ({host}:{port}): {exc}", flush=True)
        time.sleep(2.0)

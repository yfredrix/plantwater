from umqtt.robust import MQTTClient
import config
import time
import json
import os


def read_data_cert(path: str) -> bytes:
    try:
        with open(path, "rb") as f:
            data = f.read()
            if not data:
                raise Exception("No Key data found")
            return data
    except OSError as e:
        print("Error reading certificate file:", e)
        return b""


CERT_PATH = config.ssl_params.get("cert")
KEY_PATH = config.ssl_params.get("key")
UPDATE_TOPIC = getattr(
    config,
    "cert_update_topic",
    "devices/{}/cert/update".format(config.mqtt.get("client_id", "plantsensor")),
)

client = None
_pending_update = None


def _exists(path):
    try:
        os.stat(path)
        return True
    except OSError:
        return False


def _remove(path):
    if _exists(path):
        os.remove(path)


def build_client():
    global client
    config.mqtt["ssl"] = True
    config.mqtt["ssl_params"] = {
        "key": read_data_cert(KEY_PATH),
        "cert": read_data_cert(CERT_PATH),
    }
    client = MQTTClient(**config.mqtt)
    client.set_callback(_on_message)


def _on_message(topic, msg):
    # Only store the payload; the heavy work happens in check_updates()
    global _pending_update
    if topic == UPDATE_TOPIC.encode():
        _pending_update = msg


def _apply_update(payload):
    """Install new cert/key atomically. Returns True when files were replaced.

    Payload layout: 2-byte big-endian cert length + cert DER + key DER.
    """
    if len(payload) < 3:
        print("Certificate update rejected: payload too short")
        return False
    cert_len = (payload[0] << 8) | payload[1]
    new_cert = bytes(payload[2 : 2 + cert_len])
    new_key = bytes(payload[2 + cert_len :])
    # DER certificates and keys are ASN.1 SEQUENCEs (tag 0x30)
    if (
        len(new_cert) != cert_len
        or not new_key
        or new_cert[0] != 0x30
        or new_key[0] != 0x30
    ):
        print("Certificate update rejected: not valid DER data")
        return False
    try:
        for path, data in ((CERT_PATH, new_cert), (KEY_PATH, new_key)):
            with open(path + ".new", "wb") as f:
                f.write(data)
        for path in (CERT_PATH, KEY_PATH):
            _remove(path + ".bak")
            if _exists(path):
                os.rename(path, path + ".bak")
            os.rename(path + ".new", path)
        return True
    except OSError as e:
        print("Could not install certificate update:", e)
        _rollback()
        return False


def _rollback():
    for path in (CERT_PATH, KEY_PATH):
        _remove(path + ".new")
        if _exists(path + ".bak"):
            _remove(path)
            os.rename(path + ".bak", path)


def _commit():
    for path in (CERT_PATH, KEY_PATH):
        _remove(path + ".bak")


def check_updates():
    """Poll the broker and apply a pending certificate update. Call regularly."""
    global _pending_update
    try:
        client.check_msg()
    except Exception as e:
        print("Could not check MQTT messages:", e)
    if _pending_update is None:
        return
    payload, _pending_update = _pending_update, None
    if not _apply_update(payload):
        return
    print("Certificate updated, reconnecting with new certificate")
    disconnect()
    build_client()
    if not connect():
        print("Connection failed with new certificate, rolling back")
        _rollback()
        build_client()
        connect()
    else:
        _commit()


build_client()


def connect():
    try:
        client.connect()
        client.subscribe(UPDATE_TOPIC)
        print("Connected to MQTT broker")
        return True
    except Exception as e:
        print("Could not connect to MQTT broker:", e)
        return False


def publish(topic: str, msg: str):
    try:
        client.publish(topic, msg)
        print(f"Published to {topic}: {msg}")
    except Exception as e:
        print("Could not publish message:", e)
        client.reconnect()


def disconnect():
    try:
        client.disconnect()
        print("Disconnected from MQTT broker")
    except Exception as e:
        print("Could not disconnect from MQTT broker:", e)


def clear_queue():
    try:
        client.send_queue()
    except Exception as e:
        print("Could not clear MQTT queue:", e)


def send_data(temperature, humidity, soil_moisture, timestamp):
    publish(
        "sensors/Ruimtes/WoonkamerTV/Temp",
        json.dumps(
            {
                "unit": "C",
                "value": temperature,
                "time": timestamp,
            }
        ),
    )
    publish(
        "sensors/Ruimtes/WoonkamerTV/Humidity",
        json.dumps(
            {
                "unit": "%",
                "value": humidity,
                "time": timestamp,
            }
        ),
    )
    publish(
        "sensors/Ruimtes/WoonkamerTV/SoilMoisture",
        json.dumps(
            {
                "unit": "V",
                "value": soil_moisture,
                "time": timestamp,
            }
        ),
    )

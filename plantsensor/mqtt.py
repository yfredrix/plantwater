from umqtt.robust import MQTTClient
import config
import time
import json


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


key = read_data_cert(config.ssl_params.get("key"))
cert = read_data_cert(config.ssl_params.get("cert"))

config.mqtt["ssl"] = True
config.mqtt["ssl_params"] = {
    "key": key,
    "cert": cert,
}

client = MQTTClient(**config.mqtt)


def connect():
    try:
        client.connect()
        print("Connected to MQTT broker")
    except Exception as e:
        print("Could not connect to MQTT broker:", e)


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

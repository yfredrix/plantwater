import network
import time
import setup
import mqtt

from machine import reset


import sensor as sensor

sta_if = network.WLAN(network.STA_IF)

setup.connect(sta_if)
mqtt.connect()

reconnects = 0
while True:
    if not sta_if.isconnected():
        reconnects += 1
        time.sleep(30)
        setup.connect(sta_if)
        # Optional: If reconnection fails after several tries, reboot the device
        # This can be done with a counter and machine.reset()
        if not sta_if.isconnected() and reconnects >= 10:
            print("Reconnection failed, rebooting...")
            time.sleep(10)  # Give it a moment before rebooting
            reset()
        mqtt.connect()
    else:
        # Main program logic would go here
        reconnects = 0  # Reset counter on successful connection
        print("Connected to network:", sta_if.ifconfig())
        year, month, day, hour, minute, second, _, _ = time.localtime()
        temperature, humidity, soil_moisture = sensor.read_values()
        if temperature is None:
            mqtt.disconnect()
            time.sleep(5)
            sta_if.disconnect()
            continue
        try:
            mqtt.send_data(
                temperature,
                humidity,
                soil_moisture,
                f"{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}+00:00",
            )
        except Exception as e:
            print("Error sending data:", e)
            mqtt.disconnect()
            time.sleep(10)
            if sta_if.isconnected():
                mqtt.connect()
            else:
                continue
        mqtt.check_updates()
        time.sleep(1)  # Check connection every 1 second

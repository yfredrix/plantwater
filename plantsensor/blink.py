from machine import Pin, ADC
from utime import sleep
import dht

pin = Pin("LED", Pin.OUT)
sensor = dht.DHT11(Pin(22))
soilsensor = ADC(Pin(26))

print("LED starts flashing...")
while True:
    try:
        pin.toggle()
        sensor.measure()  # measure temperature and humidity
        reading = soilsensor.read_u16()  # read soil moisture
        print("Soil moisture: {}".format(reading))  # log soil moisture
        print("Temperature and humidity measured.")  # log measurement
        print(
            "Temperature: {}°C, Humidity: {}%".format(
                sensor.temperature(), sensor.humidity()
            )
        )
        sleep(1)  # sleep 1sec
    except OSError as e:
        print("Failed to read sensor.")
    except KeyboardInterrupt:
        break
pin.off()
print("Finished.")

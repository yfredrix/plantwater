import time
import dht


from machine import Pin, ADC

led = Pin("LED", Pin.OUT)
sensordht = dht.DHT11(Pin(22))
soilsensor = ADC(Pin(26))


def read_values():
    print("LED starts flashing...")
    try:
        led.toggle()
        sensordht.measure()  # measure temperature and humidity
        reading = soilsensor.read_u16()  # read soil moisture
        print("Soil moisture: {}".format(reading))  # log soil moisture
        print("Temperature and humidity measured.")  # log measurement
        print(
            "Temperature: {}°C, Humidity: {}%".format(
                sensordht.temperature(), sensordht.humidity()
            )
        )
        time.sleep(2)
    except OSError as e:
        print("Failed to read sensor.")
    except KeyboardInterrupt:
        return None, None, None
    return sensordht.temperature(), sensordht.humidity(), reading


def toggle_led(pin: Pin):
    pin.toggle()

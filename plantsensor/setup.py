import network
import ntptime
import time

import config


def connect(wlan: network.WLAN):
    # Connect to WLAN
    wlan.active(True)
    wlan.connect(config.ssid, config.password)
    counter = 0
    while wlan.isconnected() == False and counter <= 15:
        counter += 1
        print("Waiting for connection...; Attempt %d" % counter)
        time.sleep(2)
    if wlan.isconnected():
        time.sleep(5)
        set_time()


def set_time():
    # Set the RTC from NTP
    try:
        print("Local time before synchronization：%s" % str(time.localtime()))
        ntptime.settime()
        print("Time set from NTP")
        print("Local time after synchronization：%s" % str(time.localtime()))
    except:
        print("Could not set time from NTP")

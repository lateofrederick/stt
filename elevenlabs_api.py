import queue

import paho.mqtt.client as mqtt

job_queue = queue.Queue()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"Connected to Broker! (Code: {reason_code})")
        client.subscribe("audio/send")
    else:
        print(f"Failed to connect: {reason_code}")


def on_message(client, userdata, msg):
    payload = msg.payload.hex()
    print(f"[Payload received]: {payload}")
    job_queue.put(payload)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message

client.connect("test.mosquitto.org", 1883, 60)

client.loop_start()

try:
    while True:
        message = job_queue.get()
        # send information to eleven labs here

        result = ""
        api_key = "sk_a1afd97053a719282fc61700c9bd36bb50c207aa001ce5fe"
        print("[Main thread] job done. Publishing result")
        client.publish("audio/done", result)
        job_queue.task_done()
except KeyboardInterrupt:
    print("Stopping...")
    client.loop_stop()
    client.disconnect()

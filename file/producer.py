from time import sleep
from json import dumps
from kafka import KafkaProducer
from random import randrange, choices
import string

producer = KafkaProducer(
    bootstrap_servers=["127.0.0.1:9092"],
    value_serializer=lambda x: dumps(x).encode("utf-8"),
)


def push():
    for e in range(1000):
        text = "".join(choices(string.ascii_uppercase + string.digits, k=20))

        user = {"id": randrange(5), "action": text}

        metadata = producer.send("netology-spark", value=user).get(timeout=10)

        print(f"Produced message {e}: {user}, " f"offset={metadata.offset}", flush=True)

        sleep(randrange(3))


try:
    while True:
        push()
except KeyboardInterrupt:
    print("Exit")
finally:
    producer.close()

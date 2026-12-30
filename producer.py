"""Send a few order events, keyed by customer."""

import json

from confluent_kafka import Producer

from config import BOOTSTRAP_SERVERS, TOPIC

CUSTOMERS = ["alice", "bob", "carol", "dave", "erin"]


def on_delivery(err, msg):
    """Called once per record, when the broker has accepted it or sending has failed."""
    if err is not None:
        print(f"FAILED: {err}")
        return
    print(f"key={msg.key().decode():<6} -> partition {msg.partition()}, offset {msg.offset()}")


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    for order_id in range(1, 11):
        customer = CUSTOMERS[order_id % len(CUSTOMERS)]
        order = {"order_id": order_id, "customer": customer}

        # produce() only queues the record locally; it is sent in the background.
        producer.produce(TOPIC, key=customer, value=json.dumps(order), on_delivery=on_delivery)
        producer.poll(0)  # run any delivery callbacks that are ready

    producer.flush()  # block until everything queued has been delivered or has failed


if __name__ == "__main__":
    main()

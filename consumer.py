"""Read order events as a member of a consumer group.

Usage: python consumer.py [group-id]
"""

import sys

from confluent_kafka import Consumer

from config import BOOTSTRAP_SERVERS, TOPIC


def main():
    group_id = sys.argv[1] if len(sys.argv) > 1 else "email-service"

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": group_id,
        # Where to start if this group has no saved position yet.
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    print(f"Group '{group_id}' reading '{TOPIC}'. Press Ctrl+C to stop.")

    try:
        while True:
            msg = consumer.poll(1.0)  # wait up to 1 second for a record
            if msg is None:
                continue
            if msg.error():
                print(f"ERROR: {msg.error()}")
                continue
            print(
                f"partition {msg.partition()}, offset {msg.offset()}, "
                f"key={msg.key().decode()}: {msg.value().decode()}"
            )
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()  # saves the group's position and leaves the group cleanly


if __name__ == "__main__":
    main()

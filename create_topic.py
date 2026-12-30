"""Create the topic. Safe to run more than once."""

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from config import BOOTSTRAP_SERVERS, NUM_PARTITIONS, TOPIC


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    # replication_factor=1 because we run a single broker: there is nowhere to copy to.
    topic = NewTopic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=1)
    future = admin.create_topics([topic])[TOPIC]

    try:
        future.result()  # wait for the broker to answer
        print(f"Created topic '{TOPIC}' with {NUM_PARTITIONS} partitions")
    except KafkaException as e:
        if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        print(f"Topic '{TOPIC}' already exists")


if __name__ == "__main__":
    main()

# Kafka learning project

Kafka 4.4.0 (Homebrew, single broker on `localhost:9092`) with the `confluent-kafka` Python client.

## Broker

```sh
brew services run kafka     # start (does not start again at login)
brew services stop kafka    # stop
```

## Scripts

```sh
uv sync                     # install dependencies into .venv
uv run python create_topic.py
uv run python producer.py
uv run python consumer.py               # group "email-service"
uv run python consumer.py analytics     # a second, independent group
```

## Inspecting the cluster

```sh
kafka-topics --bootstrap-server localhost:9092 --describe --topic orders
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group email-service
```

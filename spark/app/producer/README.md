# Kafka order producer

The sample Kafka producer implementation is in this directory:

```text
spark/app/producer/producer.py
```

It publishes five fixed JSON order events to the Kafka `orders` topic using `kafka-python`, with a two-second pause between messages.

## Run

Start Kafka from the repository root:

```powershell
docker compose up -d
```

Start the Spark Bronze stream in a separate terminal, then run the producer from the Spark working directory:

```powershell
Set-Location spark
python app/producer/producer.py
```

The producer currently uses the host broker address `localhost:9092`. If you run it inside a container, configure a broker address reachable from that container. The root Compose network advertises `kafka:29092` for clients attached to that network.

## Event schema

The sample payload fields conform to the Spark order schema in [`app/schemas/order_schema.py`](../schemas/order_schema.py). Keep producer payload changes aligned with that schema and the validation rules used by the Silver processing job.

For the complete project flow, see the [root README](../../../README.md) and [Spark job guide](../../README.md).

# Kafka time range demo

Run this on the combined `ayaan-broker-tests` branch with JDK 25 and a fresh local Kafka broker. This fixture uses Kafka `CreateTime` so the timestamps supplied by the producer determine which records match.

## Build and start the broker

From the checkout, build and extract Kafka.

```sh
./gradlew releaseTarGz
KAFKA_DEMO_DIR=$(mktemp -d)
tar -xzf core/build/distributions/kafka_2.13-4.5.0-SNAPSHOT.tgz -C "$KAFKA_DEMO_DIR"
cd "$KAFKA_DEMO_DIR/kafka_2.13-4.5.0-SNAPSHOT"
sed "s|^log.dirs=.*|log.dirs=$KAFKA_DEMO_DIR/logs|" config/server.properties > "$KAFKA_DEMO_DIR/server.properties"
bin/kafka-storage.sh format --standalone -t "$(bin/kafka-storage.sh random-uuid)" -c "$KAFKA_DEMO_DIR/server.properties"
bin/kafka-server-start.sh "$KAFKA_DEMO_DIR/server.properties" > "$KAFKA_DEMO_DIR/broker.log" 2>&1 &
KAFKA_DEMO_PID=$!
```

## Create and seed the topic

```sh
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-time-range-demo \
  --partitions 2 --replication-factor 1 --config message.timestamp.type=CreateTime \
  --config message.timestamp.before.max.ms=9223372036854775807 \
  --config message.timestamp.after.max.ms=9223372036854775807 --config retention.ms=-1

cat > "$KAFKA_DEMO_DIR/SeedTimeRangeDemo.java" <<'JAVA'
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

class SeedTimeRangeDemo {
    record Event(int partition, String timestamp, String value) { }

    public static void main(String[] args) throws Exception {
        List<Event> events = List.of(
            new Event(0, "2026-12-03T00:00:00Z", "A"),
            new Event(0, "2026-12-03T06:00:00Z", "B"),
            new Event(0, "2026-12-03T05:58:00Z", "C"),
            new Event(1, "2026-12-02T23:59:00Z", "D"),
            new Event(1, "2026-12-03T02:00:00Z", "E"));

        try (var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", "localhost:9092"),
                new StringSerializer(), new StringSerializer())) {
            for (Event event : events) {
                producer.send(new ProducerRecord<>("orders-time-range-demo", event.partition(),
                    Instant.parse(event.timestamp()).toEpochMilli(), null, event.value())).get(10, TimeUnit.SECONDS);
            }
        }
    }
}
JAVA
java -cp 'libs/*' "$KAFKA_DEMO_DIR/SeedTimeRangeDemo.java"
```

## Run the walkthrough

Read the midnight-to-06:00 UTC window across both partitions.

```sh
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders-time-range-demo \
  --from-timestamp 2026-12-03T00:00:00Z --to-timestamp 2026-12-03T06:00:00Z
```

The command prints `A`, `C`, and `E` once each and returns to the prompt. `A` precedes `C` in partition 0. `E` can appear before, between, or after them. `B` is exactly at the excluded upper bound. `C` follows `B` in offset order but has an earlier timestamp. `D` predates the window.

Repeat with a window that has no matches.

```sh
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders-time-range-demo \
  --from-timestamp 2026-12-03T06:01:00Z --to-timestamp 2026-12-03T07:00:00Z
```

The second command returns successfully with no record lines and reports zero messages on standard error.

For the 5–10 minute team walkthrough, Anton can show the CLI and its validation, Noland can explain the offset snapshot and the out-of-order record, and Ayaan can run the fixture and both commands. From the source checkout, the broker-backed verification is also runnable with Gradle.

```sh
./gradlew :tools:test --tests '*ConsoleConsumerTimestampRangeIntegrationTest'
```

When the local demo is finished, stop the broker you started with `kill "$KAFKA_DEMO_PID"`.

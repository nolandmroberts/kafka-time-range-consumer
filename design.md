# Kafka console consumer time ranges

Noland proposed adding a time window to the console consumer so an on-call engineer can find records by timestamp.

## Command and output

```sh
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders \
  --from-timestamp 2026-12-03T00:00:00Z --to-timestamp 2026-12-03T06:00:00Z
```

- Pass each timestamp flag once in ISO 8601 with an explicit offset and at most three fractional digits. Use bounds at or after the Unix epoch, with the start before the end.
- The range includes the start and excludes the end. Use the Kafka record timestamp.
- Select one `--topic` and optionally one `--partition`. Timestamp mode rejects `--include`, `--offset`, `--from-beginning`, and any explicit group ID.
- Keep the existing formatter and count only matches toward `--max-messages`. Record order follows offsets within each partition. With neither timestamp flag, use the existing consumer behavior.

## Reader design

1. Capture the selected partitions' exclusive end offsets once using the consumer's isolation level.
2. Get start offsets with one `offsetsForTimes` call. Skip missing results and starts at or past the captured end. Assign and seek the remaining partitions with auto-commit and topic auto-creation disabled.
3. Poll in short intervals and print records in the time window and below the captured end offset. Keep scanning to the captured end because a later record can have an earlier timestamp.
4. After each batch, pause partitions whose positions reached their captured end. Exit when all are done. Fail if a sought offset is lost or the read stalls past an explicit `--timeout-ms`.

## Team branches

- **Anton** added the flags, validation, and CLI tests on `anton-cli-options`. `ConsoleConsumerOptions.timestampRange()` returns the bounds in epoch milliseconds.
- **Noland** starts `noland-reader` from `anton-cli-options` and builds the reader. Test out-of-order records, offset gaps, and appends after the snapshot.
- **Ayaan** starts `ayaan-broker-tests` from `noland-reader` and writes the broker tests and demo fixture. Cover the two-partition result and an empty window.

Open each PR against the branch it started from.

## Demo

In partition 0, send A at 00:00, B at 06:00, then C at 05:58. In partition 1, send D at 23:59 the previous day and E at 02:00. All times are UTC.

The sample command prints A, C, and E once each, with A before C. An empty window exits with zero records.

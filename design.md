# Kafka console consumer time ranges

Noland Roberts proposed this Honors Project 2 feature. When an incident spans a known time window, an on-call engineer can use the existing Kafka console consumer to retrieve the relevant records without finding partition offsets first.

## Command and output

```sh
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders \
  --from-timestamp 2026-12-03T00:00:00Z --to-timestamp 2026-12-03T06:00:00Z
```

- Supply both timestamps in extended ISO 8601 date-time form with an explicit offset, such as `Z` or `-05:00`. Seconds are optional, and fractional seconds have one to three digits when present. Both bounds must be at or after the Unix epoch, and the start must precede the end.
- The range includes its start and excludes its end. It compares Kafka record timestamps, which reflect the topic's `CreateTime` or `LogAppendTime` setting. Application processing times require separate instrumentation.
- Supply one `--topic`. The command reads every partition unless `--partition` selects one. `--include`, `--offset`, `--from-beginning`, and explicit group IDs conflict with the timestamp flags. This applies to group IDs supplied by a flag, property, or configuration file.
- The standard message formatter and its configuration still control output. `--max-messages` counts only matching records across the selected partitions. Output follows offset order within each partition. Ordering across partitions is unspecified.
- Range mode assigns partitions directly, turns off auto-commit and automatic topic creation, and fails if a sought offset becomes unavailable. Without the timestamp flags, the console consumer follows its existing path.

## Reader design

1. Discover the selected partitions of the named topic. Capture their exclusive end offsets in one `endOffsets` call. Kafka supplies the high watermark for `read_uncommitted` and the last stable offset for `read_committed`.
2. Call `offsetsForTimes` once with the start timestamp for every selected partition. Skip partitions with no result or a result at or beyond the captured end. Assign the remaining partitions and seek to their returned offsets.
3. Poll in short intervals. Pass a record to the formatter only if its offset is below the captured end and its timestamp is in the requested range. A producer can append a record stamped 05:58 after one stamped 06:01, so a timestamp at or above the upper bound does not finish a partition.
4. Once the current batch is drained, use consumer positions to finish and pause partitions that have reached their captured end. This handles sparse offsets, including gaps left by compaction, and bounds the scan even as producers keep writing. An empty selection exits immediately. If `--timeout-ms` is explicitly set and the scan stops making progress, the command fails instead of reporting a completed read.

The start lookup avoids scanning older offsets. A full scan of the remaining offsets may be necessary because timestamps can arrive out of order. Captured ends fence off new writes. Retention and compaction can still change which records are available during a scan.

## Team branches

| Owner | Branch | PR base | Work |
| --- | --- | --- | --- |
| Anton | `anton-cli-options` | `trunk` | Add the flags, help text, validation, and option tests in `ConsoleConsumerOptions`. Publish this design with the first PR. |
| Noland | `noland-range-reader` | `anton-cli-options` | Implement the offset snapshot, timestamp filtering, poll completion, and CLI wiring. Test out-of-order timestamps, offset gaps, and post-snapshot records. |
| Ayaan | `ayaan-integration-tests` | `noland-range-reader` | Run the command against a Kafka broker, verify the two-partition fixture, and prepare the team demo steps. |

The options expose the two bounds together in epoch milliseconds. The reader uses those bounds and the resolved consumer configuration. Keep the three PRs open against the listed bases for the December 4 code deadline, with the fork's original `trunk` as the grading baseline.

## Verification and demo

- Options tests cover valid UTC and numeric offsets, a missing bound, invalid values, conflicting options, and disabled auto-commit.
- Reader tests exercise timestamp boundaries, out-of-order records, sparse offsets, and records that arrive beyond the captured end.
- Broker tests cover a two-partition read, an empty result, a partition with no matches, and `--max-messages`.
- For the December 7–11 walkthrough, produce A at 00:00, B at 06:00, then C at 05:58 in partition 0. In partition 1, produce D at 23:59 the previous day and E at 02:00. The midnight-to-06:00 command prints A, C, and E exactly once, with A before C. An empty window returns successfully with zero records.

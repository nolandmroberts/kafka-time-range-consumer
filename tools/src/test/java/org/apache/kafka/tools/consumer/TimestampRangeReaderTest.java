/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.tools.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TimestampRangeReaderTest {

    private static final String TOPIC = "orders";
    private static final TopicPartition P0 = new TopicPartition(TOPIC, 0);
    private static final TopicPartition P1 = new TopicPartition(TOPIC, 1);
    private static final ConsoleConsumerOptions.TimestampRange MIDNIGHT_TO_SIX =
        range("2026-12-03T00:00:00Z", "2026-12-03T06:00:00Z");

    /** The design.md demo: A, C and E are in the window; B is at the exclusive end and D is the day before. */
    private static FakeTopic demoTopic() {
        FakeTopic topic = new FakeTopic(2);
        topic.append(0, 0, "2026-12-03T00:00:00Z", "A");
        topic.append(0, 1, "2026-12-03T06:00:00Z", "B");
        topic.append(0, 2, "2026-12-03T05:58:00Z", "C");
        topic.append(1, 0, "2026-12-02T23:59:00Z", "D");
        topic.append(1, 1, "2026-12-03T02:00:00Z", "E");
        return topic;
    }

    @Test
    public void readsRecordsInWindowIncludingLateTimestamps() {
        FakeTopic topic = demoTopic();
        TimestampRangeReader reader = reader(topic, OptionalInt.empty(), MIDNIGHT_TO_SIX);

        Map<Integer, List<String>> read = readAllByPartition(reader);

        assertEquals(List.of("A", "C"), read.get(0));
        assertEquals(List.of("E"), read.get(1));
        // Partition 1 starts at E, the first record at or after the start, so D is never fetched
        assertEquals(Set.of(P0, P1), topic.assignment());
    }

    @Test
    public void readsOnlyTheSelectedPartition() {
        FakeTopic topic = demoTopic();
        TimestampRangeReader reader = reader(topic, OptionalInt.of(1), MIDNIGHT_TO_SIX);

        assertEquals(Map.of(1, List.of("E")), readAllByPartition(reader));
        assertEquals(Set.of(P1), topic.assignment());
    }

    @Test
    public void finishesImmediatelyWhenNoRecordIsAtOrAfterTheStart() {
        FakeTopic topic = demoTopic();
        TimestampRangeReader reader = reader(topic, OptionalInt.empty(),
            range("2026-12-04T00:00:00Z", "2026-12-05T00:00:00Z"));

        assertNull(reader.next());
        assertTrue(topic.assignment().isEmpty());
    }

    @Test
    public void finishesWhenTheScannedSliceHasNoRecordInTheWindow() {
        FakeTopic topic = demoTopic();
        // Partition 0 starts at B (06:00), then scans past C (05:58), which is before the window
        TimestampRangeReader reader = reader(topic, OptionalInt.of(0),
            range("2026-12-03T05:59:00Z", "2026-12-03T05:59:30Z"));

        assertNull(reader.next());
        assertEquals(3, topic.position(P0));
    }

    @Test
    public void skipsPartitionsWithNoRecords() {
        FakeTopic topic = new FakeTopic(2);
        topic.append(0, 0, "2026-12-03T01:00:00Z", "A");

        TimestampRangeReader reader = reader(topic, OptionalInt.empty(), MIDNIGHT_TO_SIX);

        assertEquals(Map.of(0, List.of("A")), readAllByPartition(reader));
        assertEquals(Set.of(P0), topic.assignment());
    }

    @Test
    public void ignoresRecordsAppendedAfterTheReadStarts() {
        FakeTopic topic = demoTopic();
        TimestampRangeReader reader = reader(topic, OptionalInt.of(0), MIDNIGHT_TO_SIX);

        // In the window, but written after the end offsets were captured
        topic.append(0, 3, "2026-12-03T03:00:00Z", "late-append");

        assertEquals(Map.of(0, List.of("A", "C")), readAllByPartition(reader));
    }

    @Test
    public void readsAcrossOffsetGaps() {
        FakeTopic topic = new FakeTopic(1);
        // Compaction left gaps between offsets
        topic.append(0, 0, "2026-12-03T01:00:00Z", "first");
        topic.append(0, 4, "2026-12-03T02:00:00Z", "second");
        topic.append(0, 9, "2026-12-03T03:00:00Z", "third");

        TimestampRangeReader reader = reader(topic, OptionalInt.empty(), MIDNIGHT_TO_SIX);

        assertEquals(Map.of(0, List.of("first", "second", "third")), readAllByPartition(reader));
    }

    @Test
    public void finishesWhenTheLogEndsWithAMarker() {
        FakeTopic topic = new FakeTopic(1);
        topic.append(0, 0, "2026-12-03T01:00:00Z", "first");
        topic.append(0, 1, "2026-12-03T02:00:00Z", "second");
        // Offset 2 is a transaction commit marker: it moves the end offset but is never returned
        topic.updateEndOffsets(Map.of(P0, 3L));
        // The first poll returns both records; the second moves the position past the marker,
        // as a real consumer does
        topic.schedulePollTask(() -> { });
        topic.schedulePollTask(() -> topic.seek(P0, 3L));

        TimestampRangeReader reader = reader(topic, OptionalInt.empty(), MIDNIGHT_TO_SIX);

        assertEquals(Map.of(0, List.of("first", "second")), readAllByPartition(reader));
    }

    @Test
    public void failsWhenTheReadStopsMakingProgress() {
        FakeTopic topic = new FakeTopic(1);
        topic.append(0, 0, "2026-12-03T01:00:00Z", "first");
        // The end offset says offset 1 exists, but the consumer never gets past it
        topic.updateEndOffsets(Map.of(P0, 2L));

        TimestampRangeReader reader = new TimestampRangeReader(topic, TOPIC, OptionalInt.empty(),
            MIDNIGHT_TO_SIX, 1000, new MockTime(100));

        assertEquals("first", value(reader.next()));
        assertThrows(TimeoutException.class, reader::next);
    }

    @Test
    public void rejectsAMissingTopic() {
        FakeTopic topic = new FakeTopic(1);
        assertThrows(IllegalArgumentException.class, () -> new TimestampRangeReader(topic, "missing",
            OptionalInt.empty(), MIDNIGHT_TO_SIX, Long.MAX_VALUE, Time.SYSTEM));
    }

    @Test
    public void rejectsAMissingPartition() {
        FakeTopic topic = new FakeTopic(2);
        assertThrows(IllegalArgumentException.class, () -> reader(topic, OptionalInt.of(5), MIDNIGHT_TO_SIX));
    }

    private static TimestampRangeReader reader(FakeTopic topic, OptionalInt partition, ConsoleConsumerOptions.TimestampRange range) {
        return new TimestampRangeReader(topic, TOPIC, partition, range, Long.MAX_VALUE, Time.SYSTEM);
    }

    private static Map<Integer, List<String>> readAllByPartition(TimestampRangeReader reader) {
        Map<Integer, List<String>> read = new HashMap<>();
        ConsumerRecord<byte[], byte[]> record;
        while ((record = reader.next()) != null) {
            read.computeIfAbsent(record.partition(), p -> new ArrayList<>()).add(value(record));
        }
        return read;
    }

    private static ConsoleConsumerOptions.TimestampRange range(String from, String to) {
        return new ConsoleConsumerOptions.TimestampRange(millis(from), millis(to));
    }

    private static long millis(String isoTimestamp) {
        return Instant.parse(isoTimestamp).toEpochMilli();
    }

    private static String value(ConsumerRecord<byte[], byte[]> record) {
        return new String(record.value(), StandardCharsets.UTF_8);
    }

    /**
     * A MockConsumer backed by an in-memory log per partition. MockConsumer does not implement
     * offsetsForTimes, and only accepts records for assigned partitions, so this class keeps the log
     * itself and hands records to MockConsumer when the reader assigns a partition.
     */
    private static final class FakeTopic extends MockConsumer<byte[], byte[]> {
        private final Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> logs = new HashMap<>();

        FakeTopic(int partitions) {
            super(AutoOffsetResetStrategy.NONE.name());
            List<PartitionInfo> infos = new ArrayList<>();
            Map<TopicPartition, Long> ends = new HashMap<>();
            for (int p = 0; p < partitions; p++) {
                infos.add(new PartitionInfo(TOPIC, p, Node.noNode(), new Node[0], new Node[0]));
                TopicPartition tp = new TopicPartition(TOPIC, p);
                logs.put(tp, new ArrayList<>());
                ends.put(tp, 0L);
            }
            updatePartitions(TOPIC, infos);
            updateEndOffsets(ends);
        }

        void append(int partition, long offset, String timestamp, String value) {
            TopicPartition tp = new TopicPartition(TOPIC, partition);
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(TOPIC, partition, offset, millis(timestamp),
                TimestampType.CREATE_TIME, 0, bytes.length, null, bytes, new RecordHeaders(), Optional.empty());
            logs.get(tp).add(record);
            updateEndOffsets(Map.of(tp, offset + 1));
            if (assignment().contains(tp)) {
                addRecord(record);
            }
        }

        @Override
        public synchronized Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> timestampsToSearch) {
            // Same contract as the broker: the earliest offset whose timestamp is at or after the target
            Map<TopicPartition, OffsetAndTimestamp> result = new HashMap<>();
            timestampsToSearch.forEach((tp, target) -> result.put(tp, logs.get(tp).stream()
                .filter(r -> r.timestamp() >= target)
                .findFirst()
                .map(r -> new OffsetAndTimestamp(r.offset(), r.timestamp()))
                .orElse(null)));
            return result;
        }

        @Override
        public synchronized void assign(Collection<TopicPartition> partitions) {
            super.assign(partitions);
            for (TopicPartition tp : partitions) {
                logs.get(tp).forEach(this::addRecord);
            }
        }
    }
}

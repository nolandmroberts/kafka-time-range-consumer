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
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

@Timeout(10)
public class TimestampRangeReaderTest {

    private static final String TOPIC = "orders";
    private static final TopicPartition PARTITION_0 = new TopicPartition(TOPIC, 0);
    private static final TopicPartition PARTITION_1 = new TopicPartition(TOPIC, 1);

    @Test
    public void shouldDrainAnOutOfOrderBatchWithoutReadingPastTheSnapshot() throws IOException {
        try (MockConsumer<byte[], byte[]> consumer = consumerWithEnds(Map.of(PARTITION_0, 10L))) {
            doReturn(Map.of(PARTITION_0, new OffsetAndTimestamp(5, 10_000)))
                .when(consumer).offsetsForTimes(Map.of(PARTITION_0, 10_000L));
            consumer.schedulePollTask(() -> {
                addRecord(consumer, 5, 10_000);
                addRecord(consumer, 6, 20_000);
                addRecord(consumer, 7, 9_500);
                addRecord(consumer, 8, 19_000);
                addRecord(consumer, 9, 20_001);
                addRecord(consumer, 10, 16_000);
            });

            TimestampRangeReader reader = new TimestampRangeReader(options("1000"), consumer);

            assertEquals(5L, reader.receive().offset());
            assertEquals(8L, reader.receive().offset());
            assertNull(reader.receive());
            assertEquals(Set.of(PARTITION_0), consumer.paused());
        }
    }

    @Test
    public void shouldFinishWhenPositionAdvancesWithoutAnotherRecord() throws IOException {
        try (MockConsumer<byte[], byte[]> consumer = consumerWithEnds(Map.of(PARTITION_0, 20L))) {
            doReturn(Map.of(PARTITION_0, new OffsetAndTimestamp(12, 10_000)))
                .when(consumer).offsetsForTimes(Map.of(PARTITION_0, 10_000L));
            consumer.schedulePollTask(() -> addRecord(consumer, 12, 12_000));
            consumer.schedulePollTask(() -> consumer.seek(PARTITION_0, 20));

            TimestampRangeReader reader = new TimestampRangeReader(options("1000"), consumer);

            assertEquals(12L, reader.receive().offset());
            assertNull(reader.receive());
            assertEquals(Set.of(PARTITION_0), consumer.paused());
        }
    }

    @Test
    public void shouldFinishImmediatelyWithNoStartOffsetsBeforeTheSnapshot() throws IOException {
        try (MockConsumer<byte[], byte[]> consumer = consumerWithEnds(Map.of(PARTITION_0, 9L, PARTITION_1, 10L))) {
            Map<TopicPartition, OffsetAndTimestamp> startOffsets = new HashMap<>();
            startOffsets.put(PARTITION_0, null);
            startOffsets.put(PARTITION_1, new OffsetAndTimestamp(10, 11_000));
            doReturn(startOffsets).when(consumer).offsetsForTimes(Map.of(PARTITION_0, 10_000L, PARTITION_1, 10_000L));

            TimestampRangeReader reader = new TimestampRangeReader(options("0"), consumer);

            assertNull(reader.receive());
            assertTrue(consumer.assignment().isEmpty());
        }
    }

    @Test
    public void shouldReportATimeoutWhenTheSnapshotIsIncomplete() throws IOException {
        try (MockConsumer<byte[], byte[]> consumer = consumerWithEnds(Map.of(PARTITION_0, 20L))) {
            doReturn(Map.of(PARTITION_0, new OffsetAndTimestamp(12, 10_000)))
                .when(consumer).offsetsForTimes(Map.of(PARTITION_0, 10_000L));

            TimestampRangeReader reader = new TimestampRangeReader(options("0"), consumer);

            assertThrows(TimeoutException.class, reader::receive);
        }
    }

    private static ConsoleConsumerOptions options(String timeoutMs) throws IOException {
        return new ConsoleConsumerOptions(new String[] {
            "--bootstrap-server", "localhost:9092", "--topic", TOPIC,
            "--from-timestamp", "1970-01-01T00:00:10Z", "--to-timestamp", "1970-01-01T00:00:20Z",
            "--timeout-ms", timeoutMs
        });
    }

    private static MockConsumer<byte[], byte[]> consumerWithEnds(Map<TopicPartition, Long> endOffsets) {
        MockConsumer<byte[], byte[]> consumer = spy(new MockConsumer<>("none"));
        consumer.updatePartitions(TOPIC, endOffsets.keySet().stream().map(partition ->
            new PartitionInfo(TOPIC, partition.partition(), Node.noNode(), new Node[0], new Node[0])).toList());
        consumer.updateEndOffsets(endOffsets);
        return consumer;
    }

    private static void addRecord(MockConsumer<byte[], byte[]> consumer, long offset, long timestamp) {
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, offset, timestamp, TimestampType.CREATE_TIME, -1, 1,
            null, new byte[] {1}, new RecordHeaders(), Optional.empty()));
    }
}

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

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.tools.ToolsTestUtils;

import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_MIN_ISR_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

@ClusterTestDefaults(types = {Type.KRAFT})
@Timeout(60)
public class ConsoleConsumerTimestampRangeIntegrationTest {

    private static final String TOPIC = "orders-time-range-demo";
    private static final String FROM = "2026-12-03T00:00:00Z";
    private static final String TO = "2026-12-03T06:00:00Z";

    @ClusterTest
    public void shouldPrintMatchingRecordsFromBothPartitions(ClusterInstance cluster) throws Exception {
        seedDemoRecords(cluster);

        List<String> output = readRange(cluster, FROM, TO);

        assertEquals(List.of("A", "C", "E"), output.stream().sorted().toList());
        assertTrue(output.indexOf("A") < output.indexOf("C"));
    }

    @ClusterTest
    public void shouldFinishWhenSomeOrAllPartitionsHaveNoMatches(ClusterInstance cluster) throws Exception {
        seedDemoRecords(cluster);

        assertEquals(List.of("E"), readRange(cluster, "2026-12-03T01:00:00Z", "2026-12-03T03:00:00Z"));
        assertEquals(List.of(), readRange(cluster, "2026-12-03T06:01:00Z", "2026-12-03T07:00:00Z"));
    }

    @ClusterTest
    public void shouldApplyTheMessageLimitToMatchingRecordsInTheRequestedPartition(ClusterInstance cluster) throws Exception {
        seedDemoRecords(cluster);

        assertEquals(List.of("A", "C"), readRange(cluster, FROM, TO, "--partition", "0", "--max-messages", "2"));
        assertEquals(List.of("A"), readRange(cluster, FROM, TO, "--partition", "0", "--max-messages", "1"));
        assertEquals(List.of("E"), readRange(cluster, FROM, TO, "--partition", "1"));
    }

    @ClusterTest
    public void shouldExcludeAMatchingRecordAppendedAfterTheSnapshot(ClusterInstance cluster) throws Exception {
        seedDemoRecords(cluster);
        ConsoleConsumerOptions options = options(cluster, FROM, TO, "--partition", "0");
        List<TopicPartition> partitions = List.of(new TopicPartition(TOPIC, 0));

        try (Producer<byte[], byte[]> producer = cluster.producer();
             Consumer<byte[], byte[]> consumer = spy(new KafkaConsumer<>(options.consumerProps(),
                 new ByteArrayDeserializer(), new ByteArrayDeserializer()))) {
            // Append after capturing the end offset and before the reader polls.
            doAnswer(invocation -> {
                Object endOffsets = invocation.callRealMethod();
                send(producer, 0, "2026-12-03T01:00:00Z", "F");
                return endOffsets;
            }).when(consumer).endOffsets(partitions);

            TimestampRangeReader reader = new TimestampRangeReader(consumer, TOPIC, options.partitionArg(),
                options.timestampRange().orElseThrow(), options.timeoutMs(), Time.SYSTEM);
            List<String> values = new ArrayList<>();
            for (ConsumerRecord<byte[], byte[]> record = reader.next(); record != null; record = reader.next()) {
                values.add(new String(record.value(), StandardCharsets.UTF_8));
            }

            verify(consumer).endOffsets(partitions);
            assertEquals(List.of("A", "C"), values);
        }
    }

    @ClusterTest(serverProperties = {
        @ClusterConfigProperty(key = TRANSACTIONS_TOPIC_MIN_ISR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
    })
    public void shouldFinishAtTheLastStableOffsetInReadCommittedMode(ClusterInstance cluster) throws Exception {
        seedDemoRecords(cluster);
        try (Producer<byte[], byte[]> producer = cluster.producer(Map.of(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "range-demo"))) {
            producer.initTransactions();
            producer.beginTransaction();
            try {
                send(producer, 0, "2026-12-03T01:00:00Z", "F");

                assertEquals(List.of("A", "C"),
                    readRange(cluster, FROM, TO, "--partition", "0", "--isolation-level", "read_committed"));
                assertEquals(List.of("A", "C", "F"), readRange(cluster, FROM, TO, "--partition", "0"));
            } finally {
                producer.abortTransaction();
            }
        }
    }

    private static void seedDemoRecords(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, 2, (short) 1, Map.of(
            TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, "CreateTime",
            TopicConfig.MESSAGE_TIMESTAMP_BEFORE_MAX_MS_CONFIG, Long.toString(Long.MAX_VALUE),
            TopicConfig.MESSAGE_TIMESTAMP_AFTER_MAX_MS_CONFIG, Long.toString(Long.MAX_VALUE)));
        try (Producer<byte[], byte[]> producer = cluster.producer()) {
            send(producer, 0, FROM, "A");
            send(producer, 0, TO, "B");
            send(producer, 0, "2026-12-03T05:58:00Z", "C");
            send(producer, 1, "2026-12-02T23:59:00Z", "D");
            send(producer, 1, "2026-12-03T02:00:00Z", "E");
        }
    }

    private static void send(Producer<byte[], byte[]> producer, int partition, String timestamp, String value) throws Exception {
        producer.send(new ProducerRecord<>(TOPIC, partition, Instant.parse(timestamp).toEpochMilli(), null,
            value.getBytes(StandardCharsets.UTF_8))).get(10, TimeUnit.SECONDS);
    }

    private static List<String> readRange(ClusterInstance cluster, String from, String to, String... extra) throws IOException {
        ConsoleConsumerOptions options = options(cluster, from, to, extra);
        return ToolsTestUtils.captureStandardOut(() -> ConsoleConsumer.run(options)).lines().toList();
    }

    private static ConsoleConsumerOptions options(ClusterInstance cluster, String from, String to, String... extra) throws IOException {
        List<String> args = new ArrayList<>(List.of(
            "--bootstrap-server", cluster.bootstrapServers(), "--topic", TOPIC, "--timeout-ms", "10000",
            "--from-timestamp", from, "--to-timestamp", to));
        args.addAll(List.of(extra));
        return new ConsoleConsumerOptions(args.toArray(String[]::new));
    }
}

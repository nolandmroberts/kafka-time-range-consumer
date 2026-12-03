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
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

/** Reads a bounded snapshot of one topic using record timestamps. */
final class TimestampRangeReader {
    private static final long POLL_INTERVAL_MS = 1000;

    private final Consumer<byte[], byte[]> consumer;
    private final ConsoleConsumerOptions.TimestampRange range;
    private final long timeoutMs;
    private final Map<TopicPartition, Long> pendingEnds = new HashMap<>();
    private Iterator<ConsumerRecord<byte[], byte[]>> records = Collections.emptyIterator();

    TimestampRangeReader(ConsoleConsumerOptions options, Consumer<byte[], byte[]> consumer) {
        this.consumer = consumer;
        range = options.timestampRange().orElseThrow();
        timeoutMs = options.timeoutMs();

        String topic = options.topicArg().orElseThrow();
        OptionalInt partition = options.partitionArg();
        List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
            .filter(info -> partition.isEmpty() || info.partition() == partition.getAsInt())
            .map(info -> new TopicPartition(topic, info.partition()))
            .toList();
        if (partitions.isEmpty()) {
            throw new IllegalArgumentException("No matching partitions for topic " + topic +
                (partition.isPresent() ? " and partition " + partition.getAsInt() : ""));
        }

        Map<TopicPartition, Long> snapshotEnds = consumer.endOffsets(partitions);
        Map<TopicPartition, Long> startTimestamps = new HashMap<>();
        partitions.forEach(tp -> startTimestamps.put(tp, range.fromInclusiveMs()));
        Map<TopicPartition, OffsetAndTimestamp> startOffsets = consumer.offsetsForTimes(startTimestamps);

        Map<TopicPartition, Long> seeks = new HashMap<>();
        for (TopicPartition tp : partitions) {
            OffsetAndTimestamp start = startOffsets.get(tp);
            long end = snapshotEnds.get(tp);
            if (start != null && start.offset() < end) {
                seeks.put(tp, start.offset());
                pendingEnds.put(tp, end);
            }
        }
        if (!seeks.isEmpty()) {
            consumer.assign(seeks.keySet());
            seeks.forEach(consumer::seek);
        }
    }

    /** Returns the next matching record, or null once every partition reaches its captured end. */
    ConsumerRecord<byte[], byte[]> receive() {
        Timer idleTimer = Time.SYSTEM.timer(timeoutMs);
        boolean polledWithoutProgress = false;
        while (!pendingEnds.isEmpty()) {
            while (records.hasNext()) {
                ConsumerRecord<byte[], byte[]> record = records.next();
                Long end = pendingEnds.get(new TopicPartition(record.topic(), record.partition()));
                if (end != null && record.offset() < end &&
                    record.timestamp() >= range.fromInclusiveMs() && record.timestamp() < range.toExclusiveMs()) {
                    return record;
                }
            }

            // Poll advances positions for the entire batch, so consult them after draining it.
            pauseCompletedPartitions();
            if (pendingEnds.isEmpty()) {
                break;
            }

            idleTimer.update();
            if (polledWithoutProgress && idleTimer.isExpired()) {
                throw new TimeoutException("Timed out before reaching the captured end offsets for " + pendingEnds.keySet());
            }
            ConsumerRecords<byte[], byte[]> batch = consumer.poll(Duration.ofMillis(Math.min(POLL_INTERVAL_MS, idleTimer.remainingMs())));
            records = batch.iterator();
            polledWithoutProgress = batch.isEmpty() && batch.nextOffsets().isEmpty();
            if (!polledWithoutProgress) {
                idleTimer.updateAndReset(timeoutMs);
            }
        }
        return null;
    }

    private void pauseCompletedPartitions() {
        List<TopicPartition> completed = pendingEnds.entrySet().stream()
            .filter(entry -> consumer.position(entry.getKey()) >= entry.getValue())
            .map(Map.Entry::getKey)
            .toList();
        if (!completed.isEmpty()) {
            consumer.pause(completed);
            completed.forEach(pendingEnds::remove);
        }
    }
}

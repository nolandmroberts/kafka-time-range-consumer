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
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.utils.Time;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

/**
 * Reads the records of one topic whose timestamps fall in {@code [from, to)} and then stops.
 *
 * <p>Record timestamps are not guaranteed to increase with offset, so the reader cannot stop at the
 * first record stamped at or after {@code to}: a later record may carry an earlier timestamp.
 * Instead it works on a fixed slice of each partition:
 * <ol>
 *   <li>Snapshot each partition's end offset when the reader is created. Records appended after
 *       that are never read, so the read always terminates.</li>
 *   <li>Start each partition at the first record stamped at or after {@code from}, found with
 *       {@link Consumer#offsetsForTimes}. Every earlier offset is stamped before {@code from}.
 *       Partitions with no such record, or whose start is already at the snapshot end, are skipped.</li>
 *   <li>Read up to the snapshot end and return only records whose timestamps fall in the window.</li>
 *   <li>Pause each partition whose position reaches its snapshot end; finish when none remain.</li>
 * </ol>
 *
 * <p>The consumer is used with manual assignment, so no consumer group or committed offsets are involved.
 */
final class TimestampRangeReader {

    static final long MAX_POLL_INTERVAL_MS = 500;

    private final Consumer<byte[], byte[]> consumer;
    private final long fromInclusiveMs;
    private final long toExclusiveMs;
    private final long timeoutMs;
    private final Duration pollInterval;
    private final Time time;

    /** Partitions still being read, mapped to their exclusive snapshot end offset. */
    private final Map<TopicPartition, Long> unfinished = new HashMap<>();
    /** Last observed position of each unfinished partition, used to detect a stalled read. */
    private final Map<TopicPartition, Long> lastPositions = new HashMap<>();
    private Iterator<ConsumerRecord<byte[], byte[]>> batch = Collections.emptyIterator();
    private long lastProgressMs;

    TimestampRangeReader(Consumer<byte[], byte[]> consumer,
                         String topic,
                         OptionalInt partition,
                         ConsoleConsumerOptions.TimestampRange range,
                         long timeoutMs,
                         Time time) {
        this.consumer = consumer;
        this.fromInclusiveMs = range.fromInclusiveMs();
        this.toExclusiveMs = range.toExclusiveMs();
        this.timeoutMs = timeoutMs;
        this.pollInterval = Duration.ofMillis(Math.min(timeoutMs, MAX_POLL_INTERVAL_MS));
        this.time = time;

        List<TopicPartition> partitions = selectPartitions(topic, partition);

        // Snapshot the ends before looking up the starts, so every start is compared with an end
        // that was current when the read began.
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
        Map<TopicPartition, Long> searchTimestamps = new HashMap<>();
        for (TopicPartition tp : partitions) {
            searchTimestamps.put(tp, fromInclusiveMs);
        }
        Map<TopicPartition, OffsetAndTimestamp> startOffsets = consumer.offsetsForTimes(searchTimestamps);

        for (TopicPartition tp : partitions) {
            OffsetAndTimestamp start = startOffsets.get(tp);
            Long end = endOffsets.get(tp);
            if (start != null && end != null && start.offset() < end) {
                unfinished.put(tp, end);
                lastPositions.put(tp, start.offset());
            }
        }

        consumer.assign(unfinished.keySet());
        lastPositions.forEach(consumer::seek);
        lastProgressMs = time.milliseconds();
    }

    /**
     * Returns the next record in the window, or {@code null} once every partition has been read
     * up to its snapshot end.
     *
     * @throws TimeoutException if no partition makes progress for {@code timeoutMs}
     */
    ConsumerRecord<byte[], byte[]> next() {
        while (true) {
            while (batch.hasNext()) {
                ConsumerRecord<byte[], byte[]> record = batch.next();
                if (inWindow(record)) {
                    return record;
                }
            }
            // Only retire partitions once the batch is drained: a record is judged against its
            // partition's end, which is forgotten when the partition is retired.
            retireFinishedPartitions();
            if (unfinished.isEmpty()) {
                return null;
            }
            ConsumerRecords<byte[], byte[]> records = consumer.poll(pollInterval);
            batch = records.iterator();
            checkProgress(!records.isEmpty());
        }
    }

    private List<TopicPartition> selectPartitions(String topic, OptionalInt partition) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic);
        if (infos == null || infos.isEmpty()) {
            throw new IllegalArgumentException("Topic '" + topic + "' does not exist.");
        }
        List<TopicPartition> partitions = new ArrayList<>();
        for (PartitionInfo info : infos) {
            if (partition.isEmpty() || info.partition() == partition.getAsInt()) {
                partitions.add(new TopicPartition(topic, info.partition()));
            }
        }
        if (partitions.isEmpty()) {
            throw new IllegalArgumentException("Partition " + partition.getAsInt() + " does not exist in topic '" + topic + "'.");
        }
        partitions.sort(Comparator.comparingInt(TopicPartition::partition));
        return partitions;
    }

    private boolean inWindow(ConsumerRecord<byte[], byte[]> record) {
        Long end = unfinished.get(new TopicPartition(record.topic(), record.partition()));
        return end != null
            && record.offset() < end
            && record.timestamp() >= fromInclusiveMs
            && record.timestamp() < toExclusiveMs;
    }

    private void retireFinishedPartitions() {
        List<TopicPartition> finished = new ArrayList<>();
        for (Map.Entry<TopicPartition, Long> entry : unfinished.entrySet()) {
            if (consumer.position(entry.getKey()) >= entry.getValue()) {
                finished.add(entry.getKey());
            }
        }
        if (!finished.isEmpty()) {
            consumer.pause(finished);
            finished.forEach(tp -> {
                unfinished.remove(tp);
                lastPositions.remove(tp);
            });
        }
    }

    /**
     * A poll counts as progress if it returned records or moved any position, for example past a
     * transaction marker or a gap left by compaction.
     */
    private void checkProgress(boolean receivedRecords) {
        boolean progressed = receivedRecords;
        for (TopicPartition tp : unfinished.keySet()) {
            long position = consumer.position(tp);
            Long previous = lastPositions.put(tp, position);
            if (previous == null || previous != position) {
                progressed = true;
            }
        }
        long now = time.milliseconds();
        if (progressed) {
            lastProgressMs = now;
        } else if (now - lastProgressMs >= timeoutMs) {
            throw new TimeoutException("The timestamp range read made no progress for " + timeoutMs +
                " ms. Unfinished partitions: " + unfinished.keySet());
        }
    }
}

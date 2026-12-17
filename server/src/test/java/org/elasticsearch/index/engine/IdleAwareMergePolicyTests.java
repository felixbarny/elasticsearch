/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.SerialMergeScheduler;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class IdleAwareMergePolicyTests extends ESTestCase {
    public void testOnlyScheduleTheShardWithNewWrites() throws IOException {
        var tail = new IndexSettings.TailMergePolicy(new LogByteSizeMergePolicy(), () -> TimeValue.timeValueMinutes(15), true);
        long opened = System.nanoTime() - TimeValue.timeValueHours(2).nanos();
        var write = new AtomicLong(opened);
        var indexing = new LogByteSizeMergePolicy();
        var first = new IdleAwareMergePolicy(indexing, () -> tail, write::get);
        var second = new IdleAwareMergePolicy(indexing, () -> tail, () -> opened);
        try (
            var firstDir = newDirectory();
            var secondDir = newDirectory();
            var firstWriter = new IndexWriter(firstDir, newIndexWriterConfig().setMergePolicy(first));
            var secondWriter = new IndexWriter(secondDir, newIndexWriterConfig().setMergePolicy(second))
        ) {
            firstWriter.maybeMerge();
            secondWriter.maybeMerge();
        }
        assertFalse(first.tryScheduleIdleCheck());
        write.set(System.nanoTime() - TimeValue.timeValueHours(1).nanos());
        assertTrue(first.tryScheduleIdleCheck());
        assertFalse(first.tryScheduleIdleCheck());
        assertFalse(second.tryScheduleIdleCheck());
        // A write while the task is queued must postpone the check.
        write.set(System.nanoTime());
        assertFalse(first.needsIdleCheck());
        first.finishIdleCheck();
        assertFalse(first.tryScheduleIdleCheck());
    }

    /** The initial request can open a new engine on existing segments after DLM has already checked idleness. */
    public void testInitialMergeOnNewEngine() throws IOException {
        checkMergeOnNewEngine(false);
    }

    /** After the initial merge, recovery without replaying writes must still respect the idle delay. */
    public void testRecheckOnceAfterRecovery() throws IOException {
        checkMergeOnNewEngine(true);
    }

    private void checkMergeOnNewEngine(boolean initialMergeComplete) throws IOException {
        var indexing = new LogByteSizeMergePolicy();
        indexing.setMergeFactor(32);
        var idle = new LogByteSizeMergePolicy();
        idle.setMergeFactor(2);
        var delay = new AtomicReference<>(TimeValue.timeValueMinutes(15));
        var tail = new AtomicReference<>(new IndexSettings.TailMergePolicy(idle, delay::get, initialMergeComplete));
        try (var dir = newDirectory()) {
            try (var writer = new IndexWriter(dir, newIndexWriterConfig().setMergePolicy(indexing))) {
                addSegments(writer);
            }
            long opened = System.nanoTime() - TimeValue.timeValueSeconds(1).nanos();
            var policy = new IdleAwareMergePolicy(indexing, tail::get, () -> opened);
            try (
                var writer = new IndexWriter(
                    dir,
                    newIndexWriterConfig().setMergePolicy(policy).setMergeScheduler(new SerialMergeScheduler())
                )
            ) {
                assertEquals(2, segments(writer));
                writer.maybeMerge();
                assertEquals(initialMergeComplete ? 2 : 1, segments(writer));
                // An early explicit check must not consume the normal post-recovery check.
                tail.set(new IndexSettings.TailMergePolicy(idle, delay::get, true));
                assertFalse(policy.needsIdleCheck());
                delay.set(TimeValue.timeValueMillis(1));
                assertTrue(policy.tryScheduleIdleCheck());
                writer.maybeMerge();
                policy.finishIdleCheck();
                assertEquals(1, segments(writer));
                assertFalse(policy.tryScheduleIdleCheck());
            }
        }
    }

    /** Exercise Lucene's actual explicit merge trigger and the policy switch on two successive backfills. */
    public void testMergeOncePerIdlePeriod() throws IOException {
        var indexing = new LogByteSizeMergePolicy();
        indexing.setMergeFactor(32);
        var idle = new LogByteSizeMergePolicy();
        idle.setMergeFactor(2);
        var delay = new AtomicReference<>(TimeValue.timeValueMinutes(15));
        var tail = new AtomicReference<IndexSettings.TailMergePolicy>();
        var write = new AtomicLong(System.nanoTime() - TimeValue.timeValueSeconds(1).nanos());
        var policy = new IdleAwareMergePolicy(indexing, tail::get, write::get);
        try (
            var dir = newDirectory();
            var writer = new IndexWriter(dir, newIndexWriterConfig().setMergePolicy(policy).setMergeScheduler(new SerialMergeScheduler()))
        ) {
            addSegments(writer);
            writer.maybeMerge();
            assertEquals(2, segments(writer));
            tail.set(new IndexSettings.TailMergePolicy(idle, delay::get, false));
            // A local write between the coordinator's idle check and the initial request takes precedence.
            write.set(System.nanoTime());
            writer.maybeMerge();
            assertEquals(2, segments(writer));
            write.set(System.nanoTime() - TimeValue.timeValueHours(1).nanos());
            assertFalse(policy.tryScheduleIdleCheck()); // The caller is still responsible for scheduling checks.
            writer.maybeMerge();
            assertEquals(1, segments(writer));
            tail.set(new IndexSettings.TailMergePolicy(idle, delay::get, true));
            assertFalse(policy.needsIdleCheck());

            for (int i = 0; i < 2; i++) {
                write.set(System.nanoTime());
                addSegments(writer);
                writer.maybeMerge();
                assertEquals(3, segments(writer));
                assertFalse(policy.needsIdleCheck());
                write.set(System.nanoTime() - TimeValue.timeValueHours(1).nanos());
                assertTrue(policy.needsIdleCheck());
                writer.maybeMerge();
                assertFalse(policy.needsIdleCheck());
                assertEquals(1, segments(writer));
            }

            // Disabling the delay must pick up a backfill even if no more writes or flushes arrive.
            write.set(System.nanoTime());
            addSegments(writer);
            assertEquals(3, segments(writer));
            delay.set(TimeValue.ZERO);
            assertTrue(policy.needsIdleCheck());
            writer.maybeMerge();
            assertEquals(1, segments(writer));
            assertFalse(policy.needsIdleCheck());

            write.set(System.nanoTime());
            addSegments(writer);
            assertEquals(1, segments(writer));
            assertFalse(policy.needsIdleCheck());
        }
    }

    private static void addSegments(IndexWriter writer) throws IOException {
        for (int i = 0; i < 2; i++) {
            writer.addDocument(new Document());
            writer.flush();
        }
    }

    private static int segments(IndexWriter writer) throws IOException {
        try (var reader = DirectoryReader.open(writer)) {
            return reader.leaves().size();
        }
    }
}

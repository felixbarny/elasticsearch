/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.index.FilterMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentInfos;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Select the policy at merge selection time, including follow-up rounds after a merge finishes.
 * A backfill immediately returns subsequent decisions to the indexing policy without cancelling
 * merges already selected. Explicit segment-count and expunge-deletes requests remain unchanged.
 */
final class IdleAwareMergePolicy extends FilterMergePolicy {
    private final Supplier<IndexSettings.TailMergePolicy> tailPolicy;
    private final LongSupplier lastWriteNanos;
    private final long initialWriteNanos;
    private final AtomicBoolean checkScheduled = new AtomicBoolean();
    // A recovered engine may have inherited segments from a backfill without replaying any writes.
    // Start unchecked so it gets one chance to merge after the idle delay, even in that case.
    @Nullable
    private volatile Long lastCheckedWriteNanos;

    IdleAwareMergePolicy(MergePolicy indexingPolicy, Supplier<IndexSettings.TailMergePolicy> tailPolicy, LongSupplier lastWriteNanos) {
        super(indexingPolicy);
        this.tailPolicy = tailPolicy;
        this.lastWriteNanos = lastWriteNanos;
        this.initialWriteNanos = lastWriteNanos.getAsLong();
    }

    boolean tryScheduleIdleCheck() {
        return needsIdleCheck() && checkScheduled.compareAndSet(false, true);
    }

    void finishIdleCheck() {
        checkScheduled.set(false);
    }

    boolean needsIdleCheck() {
        var tail = tailPolicy.get();
        long write = lastWriteNanos.getAsLong();
        Long checked = lastCheckedWriteNanos;
        // Reducing the delay to zero must still pick up segments flushed under the indexing policy.
        return tail != null
            && tail.automaticIdleChecksEnabled()
            && (checked == null || write != checked)
            && System.nanoTime() - write >= tail.delay().get().nanos();
    }

    @Override
    public MergeSpecification findMerges(MergeTrigger trigger, SegmentInfos infos, MergeContext context) throws IOException {
        var tail = tailPolicy.get();
        if (tail != null) {
            long write = lastWriteNanos.getAsLong();
            long delay = tail.delay().get().nanos();
            if (System.nanoTime() - write >= delay) {
                var merges = tail.policy().findMerges(trigger, infos, context);
                if (trigger == MergeTrigger.EXPLICIT || delay == 0) {
                    // With no delay, ordinary flushes already check the tail policy. Record the sampled
                    // value so a racing write still schedules another check.
                    lastCheckedWriteNanos = write;
                }
                return merges;
            }
            // DLM checks idleness before the initial request, but the request itself can open a fresh engine.
            // A post-recovery check can also be EXPLICIT. Allow either until the first local write or DLM
            // completion, without consuming the engine's normal check once the idle delay actually elapses.
            if (trigger == MergeTrigger.EXPLICIT && tail.automaticIdleChecksEnabled() == false && write == initialWriteNanos) {
                return tail.policy().findMerges(trigger, infos, context);
            }
        }
        return in.findMerges(trigger, infos, context);
    }
}

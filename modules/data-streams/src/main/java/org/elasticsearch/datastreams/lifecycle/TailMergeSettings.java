/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License, v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.datastreams.lifecycle;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;

import java.util.Map;

import static org.elasticsearch.datastreams.DataStreamsPlugin.LIFECYCLE_CUSTOM_INDEX_METADATA_KEY;

/**
 * Persist the idle policy alongside the lifecycle milestone, leaving the user's indexing policy intact.
 * The delay itself remains a live cluster setting, not a snapshot taken at rollover.
 */
record TailMergeSettings(int factor, ByteSizeValue floor) {
    private static final String FACTOR = "tail_merge_factor";
    private static final String FLOOR_BYTES = "tail_merge_floor_bytes";

    Map<String, String> asMap() {
        return Map.of(FACTOR, Integer.toString(factor), FLOOR_BYTES, Long.toString(floor.getBytes()));
    }

    @Nullable
    static TailMergeSettings from(IndexMetadata metadata) {
        var lifecycle = metadata.getCustomData(LIFECYCLE_CUSTOM_INDEX_METADATA_KEY);
        if (lifecycle == null || lifecycle.containsKey(FACTOR) == false) {
            return null;
        }
        return new TailMergeSettings(
            Integer.parseInt(lifecycle.get(FACTOR)),
            ByteSizeValue.ofBytes(Long.parseLong(lifecycle.get(FLOOR_BYTES)))
        );
    }
}

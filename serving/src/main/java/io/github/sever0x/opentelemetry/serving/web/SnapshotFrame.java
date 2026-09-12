package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;

/**
 * The full order of a session at the moment it was read: the first frame of every connection, and
 * what a run change or a reset replaces the table with on an open one.
 *
 * <p>{@code runId} is {@code null} when {@code rows} is empty - a session with no run yet has none
 * to report.
 */
public record SnapshotFrame(long seq, @Nullable Instant runId, BroadcastStatus status, List<EnrichedRow> rows) {
}

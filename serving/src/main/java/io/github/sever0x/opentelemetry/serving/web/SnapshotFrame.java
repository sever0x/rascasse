package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;

/**
 * Everything the read-model holds for a session at the moment it was read: the first frame of every
 * connection, and what a run change or a reset replaces the whole screen with on an open one.
 *
 * <p>{@code runId} is the session's run marker, not the newest row: a snapshot with no rows still
 * names the run it belongs to, so the client can drop a late frame of the run before. It is
 * {@code null} only for a session the read-model has never held. {@code feed} is the latest events,
 * oldest first; {@code session} and {@code results} are {@code null} until the processor sent one.
 */
public record SnapshotFrame(long seq, @Nullable Instant runId, BroadcastStatus status, List<EnrichedRow> rows,
		@Nullable SessionState session, List<FeedEvent> feed, @Nullable SessionResults results, List<LapProgress> laps) {
}

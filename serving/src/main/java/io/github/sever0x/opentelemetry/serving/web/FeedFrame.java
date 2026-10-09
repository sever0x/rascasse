package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;

/**
 * The feed events one tick collected for one session, each id once, ordered by event time.
 * {@code runId} is the newest run among them, by the same rule as {@link DeltaFrame}.
 */
public record FeedFrame(long seq, @Nullable Instant runId, List<FeedEvent> events) {
}

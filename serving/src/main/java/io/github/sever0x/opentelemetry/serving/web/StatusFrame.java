package io.github.sever0x.opentelemetry.serving.web;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * Replay's phase and broadcast clock. Sent when a tick finds the phase or the playhead changed, and
 * to a new viewer right after its snapshot when replay reports a playhead.
 *
 * <p>{@code playhead} is {@code null} before the run sent its first timeline record; {@code speed}
 * is {@code null} when replay could not be reached.
 */
public record StatusFrame(long seq, BroadcastStatus status, @Nullable Instant playhead, @Nullable Integer speed) {
}

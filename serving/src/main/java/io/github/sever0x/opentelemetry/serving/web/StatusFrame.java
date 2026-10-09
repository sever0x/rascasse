package io.github.sever0x.opentelemetry.serving.web;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * Replay's phase and broadcast clock. Sent when a tick finds the phase or the playhead changed, and
 * to a new viewer right after its snapshot when replay reports a playhead.
 *
 * <p>{@code playhead} is {@code null} before the run sent its first timeline record; {@code speed}
 * and {@code telemetry} are {@code null} when replay could not be reached. {@code telemetry} says
 * whether the run puts {@code car_data} and {@code location} on air, so the track map can tell a run
 * without them from one whose positions have not come yet.
 */
public record StatusFrame(long seq, BroadcastStatus status, @Nullable Instant playhead, @Nullable Integer speed,
		@Nullable Boolean telemetry) {
}

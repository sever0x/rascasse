package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.LapProgress;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;

/**
 * The open laps one tick changed for one session, merged to at most one per driver. {@code runId} is
 * the newest run among them, by the same rule as {@link DeltaFrame}.
 */
public record LapsFrame(long seq, @Nullable Instant runId, List<LapProgress> laps) {
}

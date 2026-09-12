package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;

/** The rows one tick changed for one session, merged to at most one row per driver. */
public record DeltaFrame(long seq, @Nullable Instant runId, List<EnrichedRow> rows) {
}

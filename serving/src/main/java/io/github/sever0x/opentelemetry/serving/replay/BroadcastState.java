package io.github.sever0x.opentelemetry.serving.replay;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * The body of {@code GET /replay/{sessionKey}}, read as the read plane needs it.
 *
 * <p>Unknown fields are ignored on purpose: replay may add to this body without serving having to
 * ship the same day.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record BroadcastState(BroadcastPhase phase, @Nullable Instant runId, @Nullable Instant finishedAt) {}

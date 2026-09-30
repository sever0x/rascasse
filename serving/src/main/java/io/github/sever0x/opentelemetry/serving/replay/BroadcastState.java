package io.github.sever0x.opentelemetry.serving.replay;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * The body of {@code GET /replay/{sessionKey}}, read as the read plane needs it.
 *
 * <p>{@code playhead} is the event time of the latest timeline record the run sent, {@code null}
 * until the first one; the stream carries it to the browser, which runs the broadcast clock from it.
 * {@code speed} and {@code telemetry} are the settings the run started with, {@code 0} and
 * {@code false} when no run exists.
 *
 * <p>Unknown fields are ignored on purpose: replay may add to this body without serving having to
 * ship the same day. A body without {@code speed} or {@code telemetry} reads them as {@code 0} and
 * {@code false}: Jackson 3 refuses a missing primitive by default, and the call would then fail and
 * report replay as unreachable.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record BroadcastState(BroadcastPhase phase, @Nullable Instant runId, @Nullable Instant finishedAt,
		@Nullable Instant playhead,
		@JsonSetter(nulls = Nulls.AS_EMPTY) int speed,
		@JsonSetter(nulls = Nulls.AS_EMPTY) boolean telemetry) {}

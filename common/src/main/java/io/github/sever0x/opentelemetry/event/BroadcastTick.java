package io.github.sever0x.opentelemetry.event;

import java.time.Instant;
import java.util.Objects;

/**
 * The clock of one broadcast: where on the session timeline the run stands. The value on
 * {@code broadcast.clock}, keyed by the session key. Replay sends it every 250 ms of wall time while
 * the run plays its timeline, because between two records a reader downstream has no time of the
 * broadcast of its own: the stream time of Kafka is the wall time of the send, not the time of the
 * session.
 *
 * <p>{@code playhead} moves on between records: it is the pacing anchor of the run plus the wall time
 * since then, scaled by the speed of the run. It never moves back. It does not pass the next record of
 * the timeline either, unless that record is stamped with the session start (a lap with no time of its
 * own): then the playhead keeps the time it had.
 *
 * <p>It is not an OpenF1 record and carries none. {@code runId} and {@code playhead} are never
 * {@code null}: the compact constructor rejects them, so a tick read without one fails to deserialize.
 */
public record BroadcastTick(
		long sessionKey,
		Instant runId,
		Instant playhead
) {

	public BroadcastTick {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(playhead, "playhead");
	}
}

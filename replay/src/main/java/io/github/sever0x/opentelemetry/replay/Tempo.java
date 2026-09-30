package io.github.sever0x.opentelemetry.replay;

import jakarta.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;

/**
 * The pacing of one timeline: when each record is due on the wall clock, and when the next tick of
 * the broadcast clock is. Both come from one anchor - the first record and the wall time it was taken
 * at - so the tick and the wait for the next record read the same time.
 *
 * <p>Used by the thread of one run only, so it needs no lock.
 */
final class Tempo {

	/** The wall time between two ticks. It also caps one sleep, so a long gap cannot delay a tick. */
	static final Duration TICK_INTERVAL = Duration.ofMillis(250);

	private final int speed;
	private final Instant eventStart;
	private final Instant wallStart;

	private Instant nextTickAt;

	@Nullable
	private Instant lastPlayhead;

	/** The first tick is due at once, with the first record. */
	Tempo(int speed, Instant eventStart, Instant wallStart) {
		this.speed = speed;
		this.eventStart = eventStart;
		this.wallStart = wallStart;
		this.nextTickAt = wallStart;
	}

	/** The wall time a record of this event time is due at. */
	Instant deadline(Instant eventTime) {
		return wallStart.plusNanos(Duration.between(eventStart, eventTime).toNanos() / speed);
	}

	boolean tickDue(Instant now) {
		return !now.isBefore(nextTickAt);
	}

	/**
	 * The playhead of the tick sent at {@code now}, and the next tick due {@link #TICK_INTERVAL} after
	 * it.
	 *
	 * <p>The playhead is the anchor plus the wall time since, times the speed. Two bounds hold it, in
	 * this order. First it is cut to {@code nextRecord}, the record the run waits for: a sink slower
	 * than the tempo leaves the run behind, and the tick must not show time the timeline has not
	 * reached. Then it is raised to the previous tick, and this bound wins: a record with no time of
	 * its own is stamped with the session start, and a tick waiting for it keeps the time it had
	 * instead of jumping back to that - so it can stand after {@code nextRecord}.
	 *
	 * <p>The next tick counts from {@code now}, not from the time this one was due, so a run that fell
	 * behind sends no burst to catch up: two ticks are never closer than the interval.
	 */
	Instant tick(Instant now, Instant nextRecord) {
		Instant playhead = eventStart.plus(Duration.between(wallStart, now).multipliedBy(speed));
		if (playhead.isAfter(nextRecord)) {
			playhead = nextRecord;
		}
		if (lastPlayhead != null && playhead.isBefore(lastPlayhead)) {
			playhead = lastPlayhead;
		}
		lastPlayhead = playhead;
		nextTickAt = now.plus(TICK_INTERVAL);
		return playhead;
	}

	/** How long to sleep towards {@code deadline}: no further than the next tick. */
	Duration nextSleep(Instant now, Instant deadline) {
		Duration toDeadline = Duration.between(now, deadline);
		Duration toTick = Duration.between(now, nextTickAt);
		return toTick.compareTo(toDeadline) < 0 ? toTick : toDeadline;
	}
}

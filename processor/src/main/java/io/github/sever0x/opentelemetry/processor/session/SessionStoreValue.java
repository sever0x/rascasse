package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.event.SessionState;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * A value of the {@code session-state} store, which holds two kinds of key: the session under
 * {@code "<sessionKey>"} and one driver's lap history under {@code "<sessionKey>:<driverNumber>"}.
 * The first carries {@code facts}, the header of the last state sent and the watermarks of weather and
 * race control; the second carries {@code history}. Both carry the run they belong to.
 *
 * <p>The history stays out of the contract: {@link SessionState} says only what the laps add up to.
 */
public record SessionStoreValue(
		Instant runId,
		long version,
		@Nullable Instant eventTime,
		@Nullable Instant weatherAt,
		@Nullable Instant controlAt,
		@Nullable SessionFacts facts,
		@Nullable LapHistory history
) {

	/** A session of run {@code runId} before any record changed it: version 0, nothing sent yet. */
	public static SessionStoreValue session(Instant runId) {
		return new SessionStoreValue(runId, 0, null, null, null, SessionFacts.initial(), null);
	}

	/** One driver's lap history in run {@code runId}. */
	public static SessionStoreValue history(Instant runId, LapHistory history) {
		return new SessionStoreValue(runId, 0, null, null, null, null, history);
	}

	/**
	 * This session with {@code next} as its facts, applied by a record of {@code at}. The version
	 * grows by one, and the header takes {@code at}, only when a field of the state a viewer receives
	 * changes; facts that change only in what the fold keeps for itself - a window, a driver with no
	 * best yet - are kept without a new version. Returns {@code this} when nothing changed.
	 */
	public SessionStoreValue folded(SessionFacts next, Instant at) {
		if (next.equals(facts)) {
			return this;
		}
		if (facts != null && contract(facts).equals(contract(next))) {
			return new SessionStoreValue(runId, version, eventTime, weatherAt, controlAt, next, history);
		}
		return new SessionStoreValue(runId, version + 1, at, weatherAt, controlAt, next, history);
	}

	public SessionStoreValue withWeatherAt(Instant at) {
		return new SessionStoreValue(runId, version, eventTime, at, controlAt, facts, history);
	}

	public SessionStoreValue withControlAt(Instant at) {
		return new SessionStoreValue(runId, version, eventTime, weatherAt, at, facts, history);
	}

	/**
	 * The state of this session at its version: the same on every call until the next version, so a
	 * state sent again is the state sent before. Only a session value that a record changed carries one.
	 */
	public SessionState toState(long sessionKey) {
		if (facts == null || eventTime == null) {
			throw new IllegalStateException("No state for session " + sessionKey + " at version " + version);
		}
		return facts.toState(sessionKey, runId, version, eventTime);
	}

	/** The fields of the state a viewer receives, with a blank header. */
	private SessionState contract(SessionFacts value) {
		return value.toState(0, runId, 0, Instant.EPOCH);
	}
}

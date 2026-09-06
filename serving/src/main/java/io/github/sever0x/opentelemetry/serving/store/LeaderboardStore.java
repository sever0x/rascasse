package io.github.sever0x.opentelemetry.serving.store;

import java.util.List;

/**
 * The read-model behind a seam. Phase 4 replaces Postgres in the hot path with Redis (ADR-0009);
 * hiding the storage here keeps that swap out of the listeners, the controller and the frontend -
 * the same trick {@code EventSink} plays in replay.
 *
 * <p>The boundary runs at the domain records: implementations never see {@code RawEvent} or a
 * {@code JsonNode}.
 */
public interface LeaderboardStore {

	/** Applies a position change. Repeated and out-of-order deliveries must not move the row back. */
	void upsertPosition(DriverPosition position);

	/** Applies a roster entry. STATIC data, so a plain overwrite is enough. */
	void upsertIdentity(DriverIdentity identity);

	/** Current order of the session, roster included, sorted by position. */
	List<LeaderboardRow> snapshot(long sessionKey);

	/**
	 * Clears the session's read-model before a new broadcast (DESIGN-phase3-serving §3.3). Without
	 * it the monotonic upsert would reject every event of a second run as "from the past" and the
	 * table would sit frozen on the finishing order.
	 */
	void resetSession(long sessionKey);
}

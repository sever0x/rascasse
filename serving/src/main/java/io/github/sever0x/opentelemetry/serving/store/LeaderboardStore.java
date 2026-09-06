package io.github.sever0x.opentelemetry.serving.store;

import java.util.List;

/**
 * The read-model behind an interface: the listeners write domain records into it, the controller
 * reads a snapshot out. The boundary runs at those records, so an implementation never sees a
 * {@code RawEvent} or a {@code JsonNode} and neither side depends on where the rows are kept.
 */
public interface LeaderboardStore {

	/** Applies a position change. Repeated and out-of-order deliveries must not move the row back. */
	void upsertPosition(DriverPosition position);

	/** Applies a roster entry. STATIC data, so a plain overwrite is enough. */
	void upsertIdentity(DriverIdentity identity);

	/** Current order of the session, roster included, sorted by position. */
	List<LeaderboardRow> snapshot(long sessionKey);

	/**
	 * Clears the session's read-model. Called on the restart path only.
	 *
	 * <p>This is not what makes a second broadcast visible - {@link #upsertPosition} already lets a
	 * newer run overwrite an older one. It does the part no comparison can: drop a driver the new run
	 * has no record for, and give the viewer a table that empties and fills again rather than a
	 * finishing order that rewinds.
	 *
	 * <p>Atomic against a concurrent read, so nobody sees a half-cleared session.
	 */
	void resetSession(long sessionKey);
}

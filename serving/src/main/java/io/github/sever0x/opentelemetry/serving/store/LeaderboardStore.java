package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.EnrichedRow;

import java.util.List;

/**
 * The read-model behind an interface: the listener writes rows the processor already enriched into
 * it, the controller reads a snapshot out. An implementation never sees a {@code RawEvent} - the
 * boundary is the row itself.
 */
public interface LeaderboardStore {

	/**
	 * Applies one row of a session, guarded by the row's {@code (runId, version)} against whatever
	 * this store already holds. See {@link ApplyResult} for what each outcome means.
	 */
	ApplyResult apply(EnrichedRow row);

	/** Current order of the session, sorted by position, {@code null} positions last. */
	List<EnrichedRow> snapshot(long sessionKey);

	/**
	 * Clears the session's read-model: the rows, the state, the results and the feed. Called on the
	 * restart path only.
	 *
	 * <p>This is not what makes a second broadcast visible - {@link #apply} already lets a newer run
	 * overwrite an older one on its own. It does the part no comparison can: drop a driver the new run
	 * has no record for yet, and give the viewer a table that empties and fills again rather than a
	 * finishing order that rewinds.
	 */
	void resetSession(long sessionKey);
}

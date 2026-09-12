package io.github.sever0x.opentelemetry.serving.store;

/** What {@link LeaderboardStore#apply} did with one row. */
public enum ApplyResult {

	/** The row was written: a higher version of the current run, or an equal version with a changed body. */
	APPLIED,

	/** The row was older than what the store already holds and was not written. */
	REFUSED,

	/** The row belongs to a run newer than the one the store was tracking; the session was wiped first. */
	NEW_RUN
}

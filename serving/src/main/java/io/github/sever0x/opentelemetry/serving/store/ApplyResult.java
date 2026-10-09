package io.github.sever0x.opentelemetry.serving.store;

/** What a store did with one record: a row, a session state, results or a feed event. */
public enum ApplyResult {

	/**
	 * The record was written: a higher version of the current run, or an equal version with a changed
	 * body. For a feed event, an event the feed did not hold yet.
	 */
	APPLIED,

	/** The record was not written: an older run, an older or unchanged version, or a feed event already held. */
	REFUSED,

	/** The record belongs to a run newer than the one the store was tracking; the session was wiped first. */
	NEW_RUN
}

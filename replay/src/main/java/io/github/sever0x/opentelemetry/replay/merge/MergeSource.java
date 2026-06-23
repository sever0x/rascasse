package io.github.sever0x.opentelemetry.replay.merge;

import io.github.sever0x.opentelemetry.event.RawEvent;

import java.io.Closeable;
import java.time.Instant;

/**
 * One already-sorted "tape" feeding the {@link KWayMerger}. Implementations expose a movable bookmark
 * over a sequence of {@link RawEvent}s ordered by event time.
 *
 * <p>Two implementations exist:
 * <ul>
 *   <li>{@code StreamReader} - lazy, line-by-line over a gz-JSONL TIMESERIES stream;</li>
 *   <li>{@link InMemoryTape} - a pre-sorted in-memory list, used for DERIVED_TIME (stints) whose event
 *       time is computed up front by joining with laps.</li>
 * </ul>
 */
public interface MergeSource extends Closeable {

	/** Whether a head record is available. */
	boolean hasNext();

	/** Look at the current head without moving the bookmark. */
	RawEvent peek();

	/** Event time of the current head - the merge comparator orders sources by this. */
	Instant peekTime();

	/** Return the current head and advance the bookmark to the following record. */
	RawEvent next();

	@Override
	void close();
}

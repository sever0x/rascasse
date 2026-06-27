package io.github.sever0x.opentelemetry.replay.merge;

import io.github.sever0x.opentelemetry.event.RawEvent;

import java.time.Instant;
import java.util.Iterator;
import java.util.List;

/**
 * A {@link MergeSource} backed by a pre-sorted in-memory list of {@link RawEvent}s. Used for
 * DERIVED_TIME streams (stints): their event time is not on the record but computed up front by joining
 * with laps, producing a small list that is materialized, sorted, and then merged like any other tape.
 * The list must already be sorted by event time - the merge relies on it.
 */
public class InMemoryTape implements MergeSource {

	private final Iterator<RawEvent> iterator;

	private RawEvent head;

	public InMemoryTape(List<RawEvent> sortedEvents) {
		this.iterator = sortedEvents.iterator();
		advance();
	}

	@Override
	public boolean hasNext() {
		return head != null;
	}

	@Override
	public RawEvent peek() {
		return head;
	}

	@Override
	public Instant peekTime() {
		return head.eventTime();
	}

	@Override
	public RawEvent next() {
		RawEvent current = head;
		advance();
		return current;
	}

	private void advance() {
		head = iterator.hasNext() ? iterator.next() : null;
	}

	@Override
	public void close() {
		// Nothing to release: the events are already in memory.
	}
}

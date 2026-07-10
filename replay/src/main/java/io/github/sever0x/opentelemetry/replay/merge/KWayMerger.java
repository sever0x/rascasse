package io.github.sever0x.opentelemetry.replay.merge;

import io.github.sever0x.opentelemetry.event.RawEvent;
import jakarta.validation.constraints.NotNull;

import java.io.Closeable;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.PriorityQueue;

/**
 * K-way merge over several already-sorted {@link MergeSource} tapes.
 * The loader writes each stream sorted by event time, so a single globally-sorted stream is produced by
 * repeatedly taking the earliest head among the sources - a min-heap ordered by {@link MergeSource#peekTime()}.
 *
 * <p>Memory is O(number of streams), not O(number of records): the queue holds the sources
 * (bookmarks), never the data. Each {@link #next()} pops the earliest source, takes one record, and
 * pushes the source back if it still has rows.
 */
public class KWayMerger implements Iterator<RawEvent>, Closeable {

	private final PriorityQueue<MergeSource> queue = new PriorityQueue<>(Comparator.comparing(MergeSource::peekTime));

	private final List<MergeSource> sources;

	public KWayMerger(@NotNull List<MergeSource> sources) {
		Objects.requireNonNull(sources, "sources must not be null");
		this.sources = sources;
		// Step A (one-off): seed the queue with the head of every non-empty stream.
		for (MergeSource source : sources) {
			if (source.hasNext()) {
				queue.add(source);
			}
		}
	}

	@Override
	public boolean hasNext() {
		return !queue.isEmpty();
	}

	@Override
	public RawEvent next() {
		// Step B (loop): earliest source -> take one record -> return it if not exhausted.
		MergeSource earliest = queue.poll();
		if (earliest == null) {
			throw new NoSuchElementException();
		}
		RawEvent event = earliest.next();
		if (earliest.hasNext()) {
			queue.add(earliest);
		}
		return event;
	}

	@Override
	public void close() {
		for (MergeSource source : sources) {
			source.close();
		}
	}
}
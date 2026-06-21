package io.github.sever0x.opentelemetry.replay.merge;

import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.reader.StreamReader;

import java.io.Closeable;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/**
 * K-way merge over several already-sorted {@link StreamReader} tapes (GUIDE-replay-merge-explained §4).
 * The loader writes each stream sorted by event time, so a single globally-sorted stream is produced by
 * repeatedly taking the earliest head among the readers - a min-heap ordered by {@link StreamReader#peekTime()}.
 *
 * <p>Memory is O(number of streams), not O(number of records): the queue holds the readers
 * (bookmarks), never the data. Each {@link #next()} pops the earliest reader, takes one record, and
 * pushes the reader back if it still has rows.
 */
public class KWayMerger implements Iterator<RawEvent>, Closeable {

	private final PriorityQueue<StreamReader> queue = new PriorityQueue<>(Comparator.comparing(StreamReader::peekTime));

	private final List<StreamReader> readers;

	public KWayMerger(List<StreamReader> readers) {
		this.readers = readers;
		// Step A (one-off): seed the queue with the head of every non-empty stream.
		for (StreamReader reader : readers) {
			if (reader.hasNext()) {
				queue.add(reader);
			}
		}
	}

	@Override
	public boolean hasNext() {
		return !queue.isEmpty();
	}

	@Override
	public RawEvent next() {
		// Step B (loop): earliest reader -> take one record -> return it if not exhausted.
		StreamReader earliest = queue.poll();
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
		for (StreamReader reader : readers) {
			reader.close();
		}
	}
}
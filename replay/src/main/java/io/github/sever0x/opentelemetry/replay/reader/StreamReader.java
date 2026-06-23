package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.merge.MergeSource;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Iterator;
import java.util.stream.Stream;

/**
 * Lazy "bookmark" over a single logical stream (one {@link ResolvedStream}). Reads line by line so a
 * multi-hundred-MB chunked stream like {@code car_data} never lives in memory: only the current head
 * record is held. Chunk files are concatenated into one logical tape - the loader writes them as
 * non-overlapping, monotonically increasing time windows, so reading them in order keeps the stream
 * sorted.
 *
 * <p>Contract (GUIDE-replay-merge-explained §5):
 * <ul>
 *   <li>{@link #peek()} / {@link #peekTime()} - look at the current head without moving;</li>
 *   <li>{@link #next()} - return the current head and advance to the following record;</li>
 *   <li>{@link #hasNext()} - whether a head is available.</li>
 * </ul>
 *
 * <p>Only meant for {@link StreamType.Role#TIMESERIES} streams: it dereferences
 * {@link StreamType#timestampField()}, which is {@code null} for STATIC/DERIVED_TIME.
 */
public class StreamReader implements MergeSource {

	private final StreamType type;
	private final JsonReader jsonReader;
	private final Instant sessionStart;
	private final Iterator<String> remainingFiles;

	private Stream<JsonNode> currentStream;
	private Iterator<JsonNode> currentLines;

	/** Current "peeked" record, head of this tape; {@code null} once the stream is exhausted. */
	private RawEvent head;

	public StreamReader(ResolvedStream stream, JsonReader jsonReader, Instant sessionStart) {
		this.type = stream.type();
		this.jsonReader = jsonReader;
		this.sessionStart = sessionStart;
		this.remainingFiles = stream.files().iterator();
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

	/** Event time of the current head - the merge comparator orders readers by this. */
	@Override
	public Instant peekTime() {
		return head.getTime();
	}

	@Override
	public RawEvent next() {
		RawEvent current = head;
		advance();
		return current;
	}

	/**
	 * Loads the next record into {@link #head}, crossing chunk-file boundaries as needed. Sets
	 * {@code head} to {@code null} and releases resources when no records remain.
	 */
	private void advance() {
		while ((currentLines == null || !currentLines.hasNext()) && remainingFiles.hasNext()) {
			closeCurrent();
			openNextFile();
		}
		if (currentLines != null && currentLines.hasNext()) {
			head = toEvent(currentLines.next());
		} else {
			head = null;
			closeCurrent();
		}
	}

	private void openNextFile() {
		try {
			currentStream = jsonReader.readLines(remainingFiles.next());
			currentLines = currentStream.iterator();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private RawEvent toEvent(JsonNode node) {
		return new RawEvent(type, key(node), eventTime(node), node);
	}

	private Instant eventTime(JsonNode node) {
		JsonNode value = node.get(type.timestampField());
		if (value == null || value.isNull()) {
			// e.g. laps.date_start is null for the out-lap; fall back to session start so the record
			// still merges in a sane position instead of crashing the broadcast.
			return sessionStart;
		}
		return OffsetDateTime.parse(value.asString()).toInstant();
	}

	@Nullable
	private String key(JsonNode node) {
		JsonNode value = node.get(type.partitionKey().field());
		return value != null && !value.isNull() ? value.asString() : null;
	}

	private void closeCurrent() {
		if (currentStream != null) {
			currentStream.close();
			currentStream = null;
			currentLines = null;
		}
	}

	@Override
	public void close() {
		closeCurrent();
	}
}
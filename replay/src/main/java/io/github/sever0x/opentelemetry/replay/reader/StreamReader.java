package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.merge.MergeSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Iterator;
import java.util.Objects;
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

	private static final Logger LOG = LoggerFactory.getLogger(StreamReader.class);

	private final StreamType type;
	private final JsonReader jsonReader;
	private final Instant sessionStart;
	private final long sessionKey;
	private final Instant runId;
	private final Iterator<String> remainingFiles;

	private Stream<JsonNode> currentStream;
	private Iterator<JsonNode> currentLines;

	/** Current "peeked" record, head of this tape; {@code null} once the stream is exhausted. */
	private RawEvent head;

	/** Event time of the previous head, kept only to verify the sort precondition. */
	private Instant previousEventTime;
	private long outOfOrderRecords;

	public StreamReader(ResolvedStream stream, JsonReader jsonReader, Instant sessionStart, long sessionKey, Instant runId) {
		this.type = stream.type();
		this.jsonReader = jsonReader;
		this.sessionStart = Objects.requireNonNull(sessionStart, "sessionStart must not be null");
		this.sessionKey = sessionKey;
		this.runId = Objects.requireNonNull(runId, "runId must not be null");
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
		return head.eventTime();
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
		JsonNode value = node.get(type.timestampField());
		if (value == null || value.isNull()) {
			// e.g. laps.date_start is null for the out-lap; fall back to session start so the record
			// still merges in a sane position instead of crashing the broadcast. Deliberately not
			// checked for sortedness - see checkSorted.
			return RawEvent.of(sessionKey, runId, type, sessionStart, node);
		}
		Instant eventTime = OffsetDateTime.parse(value.asString()).toInstant();
		checkSorted(eventTime);
		return RawEvent.of(sessionKey, runId, type, eventTime, node);
	}

	/**
	 * Guards the k-way merge's precondition. That the archive is sorted by event time is an empirical
	 * property of OpenF1 (verified per endpoint, plus chunks appended in window order), not a
	 * documented guarantee - and a record that goes backwards corrupts the merge output silently.
	 * Report it once per stream with the offending pair, and total at close, rather than crashing a
	 * running broadcast over a single row.
	 *
	 * <p>Only records that carry their own timestamp are compared. The session-start fallback is by
	 * construction earlier than everything else in the stream, so counting it would make every stream
	 * with a mid-file null trip the guard - {@code laps} comes back grouped by driver, and each driver's
	 * out-lap has a null {@code date_start}, so the warning would fire on every replay and say nothing
	 * about the archive.
	 */
	private void checkSorted(Instant eventTime) {
		if (previousEventTime != null && eventTime.isBefore(previousEventTime)) {
			outOfOrderRecords++;
			if (outOfOrderRecords == 1) {
				LOG.warn("Stream '{}' is not sorted by {}: {} follows {}; merge output will be out of order",
						type.id(), type.timestampField(), eventTime, previousEventTime);
			}
		}
		previousEventTime = eventTime;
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
		if (outOfOrderRecords > 0) {
			LOG.warn("Stream '{}': {} record(s) arrived out of order", type.id(), outOfOrderRecords);
		}
		closeCurrent();
	}
}

package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.processor.session.ResultsFacts;
import jakarta.annotation.Nullable;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Folds the classification, the grid and the standings into the {@code session-results} store and
 * forwards the whole {@link SessionResults} of the session under the session key, one per record read.
 *
 * <p>Replay sends these streams only once the timeline has run out, so nothing reaches
 * {@code session.results} before the broadcast ends. Each record replaces its own row - by driver, or
 * by team for the team standings - and the streams come as one snapshot, so the run is the only
 * watermark: a newer run starts the results afresh, an older one is dropped with nothing forwarded.
 * The version grows when a record changes a row; a repeat forwards the results already held, at the
 * same version.
 *
 * <p>The node never throws on a record it cannot read: such a record is logged and dropped.
 */
public class ResultsProcessor implements Processor<String, RawEvent, String, SessionResults> {

	/** Name of the {@code session-results} store this processor is wired to in {@link SessionTopology}. */
	public static final String STORE_NAME = "session-results";

	private static final Logger LOG = LoggerFactory.getLogger(ResultsProcessor.class);

	private KeyValueStore<String, SessionResults> store;
	private ProcessorContext<String, SessionResults> context;

	@Override
	public void init(ProcessorContext<String, SessionResults> context) {
		this.context = context;
		this.store = context.getStateStore(STORE_NAME);
	}

	@Override
	public void process(Record<String, RawEvent> record) {
		RawEvent event = record.value();
		StreamType type = event == null ? null : streamType(event);
		if (type == null || event.eventTime() == null || event.payload() == null) {
			LOG.warn("Results record carries no known stream, no time or no payload, dropped");
			return;
		}
		String sessionId = String.valueOf(event.sessionKey());
		SessionResults held = store.get(sessionId);

		SessionResults results = held;
		if (held == null || event.runId().isAfter(held.runId())) {
			results = ResultsFacts.empty(event.sessionKey(), event.runId(), event.eventTime());
		} else if (event.runId().isBefore(held.runId())) {
			LOG.warn("{} record for session {} belongs to a run older than the one applied there, dropped", type.id(), sessionId);
			return;
		}

		SessionResults applied = ResultsFacts.apply(results, type, event.payload());
		if (!applied.equals(results)) {
			results = new SessionResults(applied.sessionKey(), applied.runId(), applied.version() + 1, event.eventTime(),
					applied.classification(), applied.grid(), applied.drivers(), applied.teams());
		}
		if (results != held) {
			store.put(sessionId, results);
		}

		if (results.version() > 0) {
			context.forward(record.withKey(sessionId).withValue(results));
		}
	}

	@Nullable
	private static StreamType streamType(RawEvent event) {
		try {
			return StreamType.byId(event.type());
		} catch (IllegalArgumentException e) {
			LOG.warn("Record for session {} carries the unknown stream id {}, dropped", event.sessionKey(), event.type());
			return null;
		}
	}
}

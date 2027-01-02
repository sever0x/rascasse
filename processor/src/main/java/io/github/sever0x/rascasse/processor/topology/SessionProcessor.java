package io.github.sever0x.rascasse.processor.topology;

import io.github.sever0x.rascasse.event.FeedKind;
import io.github.sever0x.rascasse.event.RawEvent;
import io.github.sever0x.rascasse.event.SessionState;
import io.github.sever0x.rascasse.processor.session.LapHistory;
import io.github.sever0x.rascasse.processor.session.ParsedControl;
import io.github.sever0x.rascasse.processor.session.QualifyingRegulations;
import io.github.sever0x.rascasse.processor.session.RaceControlParser;
import io.github.sever0x.rascasse.processor.session.SessionFacts;
import io.github.sever0x.rascasse.processor.session.SessionStoreValue;
import io.github.sever0x.rascasse.processor.state.DriverKey;
import io.github.sever0x.rascasse.processor.state.Payloads;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Folds {@code sessions}, {@code race_control}, {@code weather}, {@code session-laps} and the standings before the session
 * ({@code championship_drivers_before}, {@code championship_teams_before}) into the {@code session-state}
 * store and forwards the session's {@link SessionState} under the session key, at most one per record
 * read.
 *
 * <p>The store holds the session under {@code "<sessionKey>"} and each driver's lap history under
 * {@code "<sessionKey>:<driverNumber>"}; see {@link SessionStoreValue}. A record is handled in a fixed
 * order, as in {@link EnrichProcessor}:
 * <ol>
 *   <li>the run - a newer run clears every key of the session first, an older one is dropped with
 *       nothing forwarded;</li>
 *   <li>the watermark of its type - {@code weather} must be strictly newer than the last weather
 *       applied, {@code race_control} no older than the last race control applied (race control stamps
 *       to the second, and one second can hold several records), {@code laps} must carry a later lap
 *       than the driver's history holds;</li>
 *   <li>the fold - {@link SessionFacts} and {@link LapHistory} do the work.</li>
 * </ol>
 * The version grows only when a field of the state changes. A record refused by a watermark, or one
 * that changes no field, forwards the state already held at the same version, so a state lost between
 * the changelog and the topic comes back on the next record. Nothing is forwarded before the first
 * change of the run.
 *
 * <p>The node never throws on a record it cannot read: such a record is logged and dropped.
 */
public class SessionProcessor implements Processor<String, RawEvent, String, SessionState> {

	/** Name of the {@code session-state} store this processor is wired to in {@link SessionTopology}. */
	public static final String STORE_NAME = "session-state";

	private static final Logger LOG = LoggerFactory.getLogger(SessionProcessor.class);

	private final QualifyingRegulations regulations;

	private KeyValueStore<String, SessionStoreValue> store;
	private ProcessorContext<String, SessionState> context;

	public SessionProcessor(QualifyingRegulations regulations) {
		this.regulations = regulations;
	}

	@Override
	public void init(ProcessorContext<String, SessionState> context) {
		this.context = context;
		this.store = context.getStateStore(STORE_NAME);
	}

	@Override
	public void process(Record<String, RawEvent> record) {
		RawEvent event = record.value();
		if (event == null || event.eventTime() == null || event.payload() == null) {
			LOG.warn("Session record carries no time or no payload, dropped");
			return;
		}
		String sessionId = String.valueOf(event.sessionKey());
		SessionStoreValue held = store.get(sessionId);

		SessionStoreValue session = held;
		if (held == null || event.runId().isAfter(held.runId())) {
			clear(event.sessionKey());
			session = SessionStoreValue.session(event.runId());
		} else if (event.runId().isBefore(held.runId())) {
			LOG.warn("{} record for session {} belongs to a run older than the one applied there, dropped",
					event.type(), sessionId);
			return;
		}

		SessionStoreValue updated = switch (event.type()) {
			case "race_control" -> applyControl(session, event);
			case "sessions" -> applySession(session, event);
			case "weather" -> applyWeather(session, event);
			case "laps" -> applyLap(session, event);
			case "championship_drivers_before", "championship_teams_before" -> applyStandingBefore(session, event);
			default -> {
				LOG.warn("{} is not read by the session, dropped", event.type());
				yield session;
			}
		};
		// Written back only when it changed, or when a new run starts: every put is a changelog record.
		if (updated != held) {
			store.put(sessionId, updated);
		}

		if (updated.version() > 0) {
			context.forward(record.withKey(sessionId).withValue(updated.toState(event.sessionKey())));
		}
	}

	private SessionStoreValue applyControl(SessionStoreValue session, RawEvent event) {
		Instant appliedAt = session.controlAt();
		if (appliedAt != null && event.eventTime().isBefore(appliedAt)) {
			return session;
		}
		ParsedControl control = RaceControlParser.parse(event.payload());
		SessionFacts held = factsOf(session);
		SessionFacts facts = held.onControl(control, event.eventTime(), held.rules(regulations));
		warnIfNoRules(event.sessionKey(), held, facts);
		Integer driver = control.driver();
		Long deletedMillis = control.deletedLapMillis();
		if (control.kind() == FeedKind.LAP_DELETED && driver != null && deletedMillis != null) {
			LapHistory history = history(session, event.sessionKey(), driver);
			LapHistory marked = history.onDeletion(deletedMillis);
			if (!marked.equals(history)) {
				putHistory(session, event.sessionKey(), driver, marked);
			}
			facts = facts.withHistory(driver, marked);
		}
		return session.folded(facts, event.eventTime()).withControlAt(event.eventTime());
	}

	/** The record that names the session. No watermark: a run sends one, and a repeat changes nothing. */
	private SessionStoreValue applySession(SessionStoreValue session, RawEvent event) {
		Integer year = Payloads.intField(event.payload(), "year");
		String name = Payloads.stringField(event.payload(), "session_name");
		if (year == null || name == null) {
			LOG.warn("sessions record for session {} carries no year or no name this build can read, dropped", event.sessionKey());
			return session;
		}
		SessionFacts held = factsOf(session);
		SessionFacts facts = held.onSession(year, name, regulations);
		warnIfNoRules(event.sessionKey(), held, facts);
		return session.folded(facts, event.eventTime());
	}

	/** Warns when a qualifying turns out to have no rules, and not again for the rest of the session. */
	private void warnIfNoRules(long sessionKey, SessionFacts before, SessionFacts after) {
		if (lacksRules(after) && !lacksRules(before)) {
			LOG.warn("No qualifying rules for session {} '{}' of {}: it runs with no part clock and no knock-out zone",
					sessionKey, after.sessionName(), after.year());
		}
	}

	private boolean lacksRules(SessionFacts facts) {
		return facts.qualifyingPart() != null && facts.rules(regulations) == null;
	}

	private SessionStoreValue applyWeather(SessionStoreValue session, RawEvent event) {
		Instant appliedAt = session.weatherAt();
		if (appliedAt != null && !event.eventTime().isAfter(appliedAt)) {
			return session;
		}
		return session.folded(factsOf(session).onWeather(event.payload()), event.eventTime()).withWeatherAt(event.eventTime());
	}

	/** A record of the standings before the session: no watermark, since a held entry is never replaced. */
	private SessionStoreValue applyStandingBefore(SessionStoreValue session, RawEvent event) {
		SessionFacts facts = factsOf(session).onStandingBefore(event.type(), event.payload());
		if (facts == null) {
			LOG.warn("{} record for session {} lacks a field this build can read, dropped", event.type(), event.sessionKey());
			return session;
		}
		return session.folded(facts, event.eventTime());
	}

	/** A lap record: the watermark is the driver's own lap number, which {@link LapHistory#onLap} holds. */
	private SessionStoreValue applyLap(SessionStoreValue session, RawEvent event) {
		Integer driver = event.driverNumber() != null ? event.driverNumber() : Payloads.driverNumber(event);
		if (driver == null) {
			LOG.warn("laps record for session {} carries no driver number this build can read, dropped", event.sessionKey());
			return session;
		}
		SessionFacts facts = factsOf(session);
		LapHistory history = history(session, event.sessionKey(), driver);
		LapHistory next = history.onLap(event.payload(), facts);
		if (next.equals(history)) {
			return session;
		}
		putHistory(session, event.sessionKey(), driver, next);
		return session.folded(facts.withHistory(driver, next), event.eventTime());
	}

	/** The driver's history in the session's run; a history left by another run counts as none. */
	private LapHistory history(SessionStoreValue session, long sessionKey, int driver) {
		SessionStoreValue held = store.get(new DriverKey(sessionKey, driver).format());
		LapHistory history = held == null ? null : held.history();
		if (history == null || !held.runId().equals(session.runId())) {
			return LapHistory.empty();
		}
		return history;
	}

	private void putHistory(SessionStoreValue session, long sessionKey, int driver, LapHistory history) {
		store.put(new DriverKey(sessionKey, driver).format(), SessionStoreValue.history(session.runId(), history));
	}

	private static SessionFacts factsOf(SessionStoreValue session) {
		SessionFacts facts = session.facts();
		return facts != null ? facts : SessionFacts.initial();
	}

	/**
	 * Deletes the session and every driver history of it. The driver keys share the prefix
	 * {@code "<sessionKey>:"}, which no key of another session starts with.
	 */
	private void clear(long sessionKey) {
		String sessionId = String.valueOf(sessionKey);
		List<String> keys = new ArrayList<>();
		try (KeyValueIterator<String, SessionStoreValue> drivers = store.prefixScan(sessionId + ":", Serdes.String().serializer())) {
			drivers.forEachRemaining(entry -> keys.add(entry.key));
		}
		keys.forEach(store::delete);
		store.delete(sessionId);
	}
}

package io.github.sever0x.rascasse.processor.session;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.event.FeedKind;
import io.github.sever0x.rascasse.processor.state.Payloads;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.zip.GZIPInputStream;

/**
 * Reads the archive copies under {@code fixtures/<sessionKey>/} and folds a session through
 * {@link SessionFacts} and {@link LapHistory} the way the session branch will: race control, weather
 * and laps merged by event time, a deleted lap routed to its driver's history.
 *
 * <p>A session whose laps were not copied folds race control and weather alone. Records sharing an instant keep the order race control, weather, laps. A laps record without a
 * start takes the start of the timeline, as replay gives it.
 */
final class SessionFixtures {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	private SessionFixtures() {
	}

	/** One record of the timeline. */
	record Timed(Instant at, StreamType type, JsonNode payload) {
	}

	/** Where a fold stands: the session facts and each driver's history. */
	record Fold(SessionFacts facts, Map<Integer, LapHistory> histories) {
	}

	static List<JsonNode> read(long sessionKey, String stream) {
		String path = "fixtures/" + sessionKey + "/" + stream + ".jsonl.gz";
		InputStream raw = SessionFixtures.class.getClassLoader().getResourceAsStream(path);
		if (raw == null) {
			throw new IllegalStateException("missing fixture " + path);
		}
		List<JsonNode> records = new ArrayList<>();
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(new GZIPInputStream(raw), StandardCharsets.UTF_8))) {
			String line;
			while ((line = reader.readLine()) != null) {
				if (!line.isBlank()) {
					records.add(MAPPER.readTree(line));
				}
			}
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
		return records;
	}

	static Instant at(String isoOffsetDateTime) {
		return OffsetDateTime.parse(isoOffsetDateTime).toInstant();
	}

	/** Race control, weather and laps of a session, merged by event time. */
	static List<Timed> timeline(long sessionKey, boolean withWeather) {
		List<Timed> timeline = new ArrayList<>();
		for (JsonNode record : read(sessionKey, "race_control")) {
			timeline.add(new Timed(at(record.get("date").asString()), StreamType.RACE_CONTROL, record));
		}
		if (withWeather) {
			for (JsonNode record : read(sessionKey, "weather")) {
				timeline.add(new Timed(at(record.get("date").asString()), StreamType.WEATHER, record));
			}
		}
		// Practice 2 and 3 are here for race control only; their laps are not copied.
		boolean hasLaps = SessionFixtures.class.getClassLoader().getResource("fixtures/" + sessionKey + "/laps.jsonl.gz") != null;
		for (JsonNode record : hasLaps ? read(sessionKey, "laps") : List.<JsonNode>of()) {
			JsonNode start = record.get("date_start");
			timeline.add(new Timed(start == null || start.isNull() ? Instant.EPOCH : at(start.asString()), StreamType.LAPS, record));
		}
		timeline.sort(Comparator.comparing(Timed::at));
		return timeline;
	}

	/** The rules of every qualifying the fixtures hold: 18, 15 and 12 minutes, five cars out twice, twenty cars. */
	static final QualifyingRules RULES_2023 = new QualifyingRules(
			List.of(Duration.ofMinutes(18), Duration.ofMinutes(15), Duration.ofMinutes(12)), List.of(5, 5), 20);

	/** Folds the whole timeline. */
	static Fold fold(long sessionKey, boolean withWeather) {
		return fold(sessionKey, withWeather, Instant.MAX, (timed, fold) -> { });
	}

	/**
	 * Folds the timeline up to and including {@code until}, calling {@code after} with each record and
	 * the fold right after it.
	 */
	static Fold fold(long sessionKey, boolean withWeather, Instant until, BiConsumer<Timed, Fold> after) {
		SessionFacts facts = SessionFacts.initial();
		Map<Integer, LapHistory> histories = new HashMap<>();
		for (Timed timed : timeline(sessionKey, withWeather)) {
			if (timed.at().isAfter(until)) {
				break;
			}
			switch (timed.type()) {
				case RACE_CONTROL -> {
					ParsedControl control = RaceControlParser.parse(timed.payload());
					facts = facts.onControl(control, timed.at(), RULES_2023);
					if (control.kind() == FeedKind.LAP_DELETED && control.driver() != null && control.deletedLapMillis() != null) {
						int driver = control.driver();
						LapHistory history = histories.getOrDefault(driver, LapHistory.empty()).onDeletion(control.deletedLapMillis());
						histories.put(driver, history);
						facts = facts.withHistory(driver, history);
					}
				}
				case WEATHER -> facts = facts.onWeather(timed.payload());
				case LAPS -> {
					int driver = Payloads.intField(timed.payload(), "driver_number");
					LapHistory history = histories.getOrDefault(driver, LapHistory.empty()).onLap(timed.payload(), facts);
					histories.put(driver, history);
					facts = facts.withHistory(driver, history);
				}
				default -> throw new IllegalStateException(timed.type().toString());
			}
			after.accept(timed, new Fold(facts, Map.copyOf(histories)));
		}
		return new Fold(facts, Map.copyOf(histories));
	}
}

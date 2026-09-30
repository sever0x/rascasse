package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.zip.GZIPInputStream;

/**
 * Replays a session out of the archive the way the broadcast does, so a test can drive the topology
 * with a whole race instead of with records written by hand.
 *
 * <p>The fixtures under {@code fixtures/<sessionKey>/} are copies of the archive's own gzipped JSONL,
 * because the archive itself is not in git. Ordering follows replay: the roster first, as the static
 * snapshot fired before the timeline, then every timeseries record by its own event time. A stint
 * takes the time {@code StintTimeResolver} gives it: the first stint the start of {@code lap_start},
 * a later one the start of the lap after it, else the end of {@code lap_start}, else its start, and
 * the session start when no lap joins. A lap with no start takes the session start, as the reader
 * does.
 *
 * <p>One thing here is not the broadcast: records sharing an instant keep the order of the files,
 * while the merge in replay orders them by a heap and so may hand them over the other way round.
 * Nothing in the row depends on that order - a later stint and its out-lap share an instant and
 * leave the same row either way, which {@code TyreAgeTest} pins.
 */
final class FixtureRace {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	private FixtureRace() {
	}

	/** Every record of the session, in the order the broadcast would send them. */
	static List<RawEvent> events(long sessionKey, Instant runId, Instant sessionStart, boolean withIntervals) {
		List<JsonNode> roster = read(sessionKey, "drivers");
		List<JsonNode> positions = read(sessionKey, "position");
		List<JsonNode> laps = read(sessionKey, "laps");
		List<JsonNode> stints = read(sessionKey, "stints");
		List<JsonNode> intervals = withIntervals ? read(sessionKey, "intervals") : List.of();

		List<RawEvent> events = new ArrayList<>(roster.size() + positions.size() + laps.size() + stints.size() + intervals.size());
		for (JsonNode driver : roster) {
			events.add(RawEvent.of(sessionKey, runId, StreamType.DRIVERS, sessionStart, driver));
		}

		List<RawEvent> timeseries = new ArrayList<>();
		for (JsonNode position : positions) {
			timeseries.add(RawEvent.of(sessionKey, runId, StreamType.POSITION, timeOf(position, "date", sessionStart), position));
		}
		for (JsonNode interval : intervals) {
			timeseries.add(RawEvent.of(sessionKey, runId, StreamType.INTERVALS, timeOf(interval, "date", sessionStart), interval));
		}
		for (JsonNode lap : laps) {
			timeseries.add(RawEvent.of(sessionKey, runId, StreamType.LAPS, timeOf(lap, "date_start", sessionStart), lap));
		}
		Map<String, JsonNode> lapsByKey = lapsWithStart(laps);
		for (JsonNode stint : stints) {
			timeseries.add(RawEvent.of(sessionKey, runId, StreamType.STINTS, stintTime(lapsByKey, stint, sessionStart), stint));
		}

		// A stable sort, so records sharing an instant keep the order of the files. See the note on
		// the class: that is not what the heap in replay guarantees, and no field of the row needs it.
		timeseries.sort(Comparator.comparing(RawEvent::eventTime));
		events.addAll(timeseries);
		return events;
	}

	/** The parsed records of one stream of one session, in file order. */
	static List<JsonNode> read(long sessionKey, String stream) {
		String resource = "fixtures/" + sessionKey + "/" + stream + ".jsonl.gz";
		try (InputStream raw = FixtureRace.class.getClassLoader().getResourceAsStream(resource)) {
			if (raw == null) {
				throw new IllegalStateException("No fixture " + resource);
			}
			try (BufferedReader reader = new BufferedReader(new InputStreamReader(new GZIPInputStream(raw), StandardCharsets.UTF_8))) {
				List<JsonNode> records = new ArrayList<>();
				String line;
				while ((line = reader.readLine()) != null) {
					if (!line.isBlank()) {
						records.add(MAPPER.readTree(line));
					}
				}
				return records;
			}
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/** One driver's record of one lap, for checking a lap time on screen against the archive. */
	static Optional<JsonNode> lapOf(List<JsonNode> laps, int driverNumber, int lapNumber) {
		return laps.stream()
				.filter(lap -> lap.get("driver_number").asInt() == driverNumber)
				.filter(lap -> lap.get("lap_number").asInt() == lapNumber)
				.findFirst();
	}

	/** {@code "<driver>:<lap>"} to the lap record, for laps that carry a start; the first one wins. */
	private static Map<String, JsonNode> lapsWithStart(List<JsonNode> laps) {
		Map<String, JsonNode> byKey = new HashMap<>();
		for (JsonNode lap : laps) {
			JsonNode start = lap.get("date_start");
			if (start != null && !start.isNull()) {
				byKey.putIfAbsent(lap.get("driver_number").asInt() + ":" + lap.get("lap_number").asInt(), lap);
			}
		}
		return byKey;
	}

	private static Instant stintTime(Map<String, JsonNode> lapsByKey, JsonNode stint, Instant sessionStart) {
		int driver = stint.get("driver_number").asInt();
		int lapStart = stint.get("lap_start").asInt();
		JsonNode inLap = lapsByKey.get(driver + ":" + lapStart);
		if (stint.get("stint_number").asInt() > 1) {
			JsonNode outLap = lapsByKey.get(driver + ":" + (lapStart + 1));
			if (outLap != null) {
				return timeOf(outLap, "date_start", sessionStart);
			}
			JsonNode duration = inLap == null ? null : inLap.get("lap_duration");
			if (duration != null && duration.isNumber()) {
				return timeOf(inLap, "date_start", sessionStart).plusMillis(Math.round(duration.doubleValue() * 1000));
			}
		}
		return inLap != null ? timeOf(inLap, "date_start", sessionStart) : sessionStart;
	}

	private static Instant timeOf(JsonNode record, String field, Instant fallback) {
		JsonNode value = record.get(field);
		if (value == null || value.isNull()) {
			return fallback;
		}
		return OffsetDateTime.parse(value.asString()).toInstant();
	}
}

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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.zip.GZIPInputStream;

/**
 * Replays a session out of the archive the way the broadcast does, so a test can drive the topology
 * with a whole race instead of with records written by hand.
 *
 * <p>The fixtures under {@code fixtures/<sessionKey>/} are copies of the archive's own gzipped JSONL,
 * because the archive itself is not in git. Ordering follows replay: the roster first, as the static
 * snapshot fired before the timeline, then every timeseries record by its own event time. A stint
 * takes the time {@code StintTimeResolver} gives it: the start of the first lap on its tyre, or the
 * session start when that lap has none. A lap with no start takes the session start, as the reader does.
 *
 * <p>One thing here is not the broadcast: records sharing an instant keep the order of the files,
 * while the merge in replay orders them by a heap and so may hand them over the other way round.
 * Nothing in the row depends on that order - a later stint and its out-lap share an instant and
 * leave the same row either way, which {@code TyreAgeTest} pins.
 */
final class FixtureRace {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	/**
	 * The order the timeline streams are read in, which is the order records sharing an instant keep:
	 * race control and weather before laps, as in the session fold's own tests.
	 */
	private static final List<StreamType> TIMELINE_ORDER = List.of(StreamType.POSITION, StreamType.INTERVALS,
			StreamType.RACE_CONTROL, StreamType.WEATHER, StreamType.LAPS, StreamType.STINTS, StreamType.OVERTAKES,
			StreamType.TEAM_RADIO);

	private FixtureRace() {
	}

	/** Every record of the session's row streams, in the order the broadcast would send them. */
	static List<RawEvent> events(long sessionKey, Instant runId, Instant sessionStart, boolean withIntervals) {
		Set<StreamType> streams = EnumSet.of(StreamType.DRIVERS, StreamType.POSITION, StreamType.LAPS, StreamType.STINTS);
		if (withIntervals) {
			streams.add(StreamType.INTERVALS);
		}
		return events(sessionKey, runId, sessionStart, streams);
	}

	/**
	 * Every record of {@code streams}, in the order the broadcast would send them: the roster first,
	 * then the timeline by event time. The streams that follow the timeline are not part of it - see
	 * {@link #afterTimeline}.
	 */
	static List<RawEvent> events(long sessionKey, Instant runId, Instant sessionStart, Set<StreamType> streams) {
		List<RawEvent> events = new ArrayList<>();
		if (streams.contains(StreamType.DRIVERS)) {
			for (JsonNode driver : read(sessionKey, "drivers")) {
				events.add(RawEvent.of(sessionKey, runId, StreamType.DRIVERS, sessionStart, driver));
			}
		}

		List<RawEvent> timeseries = new ArrayList<>();
		for (StreamType type : TIMELINE_ORDER) {
			if (!streams.contains(type)) {
				continue;
			}
			if (type == StreamType.STINTS) {
				timeseries.addAll(stints(sessionKey, runId, sessionStart));
				continue;
			}
			for (JsonNode record : read(sessionKey, type.id())) {
				timeseries.add(RawEvent.of(sessionKey, runId, type, timeOf(record, type.timestampField(), sessionStart), record));
			}
		}

		// A stable sort, so records sharing an instant keep the order of the files. See the note on
		// the class: that is not what the heap in replay guarantees, and no field of the row needs it.
		timeseries.sort(Comparator.comparing(RawEvent::eventTime));
		events.addAll(timeseries);
		return events;
	}

	/**
	 * The records replay sends once the timeline has run out - the results, the grid and the
	 * standings the fixtures hold for this session - stamped with the last moment of the timeline.
	 */
	static List<RawEvent> afterTimeline(long sessionKey, Instant runId, Instant lastTimelineMoment) {
		List<RawEvent> events = new ArrayList<>();
		for (StreamType type : StreamType.values()) {
			if (type.release() == StreamType.Release.AFTER_TIMELINE && has(sessionKey, type.id())) {
				for (JsonNode record : read(sessionKey, type.id())) {
					events.add(RawEvent.of(sessionKey, runId, type, lastTimelineMoment, record));
				}
			}
		}
		return events;
	}

	/** Whether the fixtures hold a copy of this stream of this session. */
	static boolean has(long sessionKey, String stream) {
		return FixtureRace.class.getClassLoader().getResource("fixtures/" + sessionKey + "/" + stream + ".jsonl.gz") != null;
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

	/**
	 * The stints with the first lap and the time {@code StintTimeResolver} gives them. A copy of its rule,
	 * because {@code processor} does not depend on {@code replay}. Left out, because no later stint of the
	 * fixtures needs it: the lap never driven after a car came in for good, and the end of the lap before
	 * as the time of a first lap with no start.
	 */
	private static List<RawEvent> stints(long sessionKey, Instant runId, Instant sessionStart) {
		Map<String, JsonNode> laps = new HashMap<>();
		for (JsonNode lap : read(sessionKey, "laps")) {
			laps.putIfAbsent(lap.get("driver_number").asInt() + ":" + lap.get("lap_number").asInt(), lap);
		}
		List<JsonNode> stints = new ArrayList<>(read(sessionKey, "stints"));
		stints.sort(Comparator.comparingInt(stint -> stint.get("stint_number").asInt()));

		Map<Integer, Integer> previousFirstLap = new HashMap<>();
		List<RawEvent> events = new ArrayList<>();
		for (JsonNode stint : stints) {
			int driver = stint.get("driver_number").asInt();
			int lapStart = stint.get("lap_start").asInt();
			int firstLap = lapStart;
			Boolean pitStop = null;
			if (stint.get("stint_number").asInt() > 1) {
				boolean taken = Objects.equals(previousFirstLap.get(driver), lapStart);
				boolean named = isOutLap(laps.get(driver + ":" + lapStart)) && !taken;
				boolean nextIsOutLap = isOutLap(laps.get(driver + ":" + (lapStart + 1)));
				firstLap = !named && (taken || nextIsOutLap) ? lapStart + 1 : lapStart;
				pitStop = named || taken || nextIsOutLap;
			}
			previousFirstLap.put(driver, firstLap);
			JsonNode lap = laps.get(driver + ":" + firstLap);
			Instant time = lap == null ? sessionStart : timeOf(lap, "date_start", sessionStart);
			events.add(RawEvent.ofStint(sessionKey, runId, time, stint, firstLap, pitStop));
		}
		return events;
	}

	private static boolean isOutLap(JsonNode lap) {
		return lap != null && lap.get("is_pit_out_lap").asBoolean();
	}

	private static Instant timeOf(JsonNode record, String field, Instant fallback) {
		JsonNode value = record.get(field);
		if (value == null || value.isNull()) {
			return fallback;
		}
		return OffsetDateTime.parse(value.asString()).toInstant();
	}
}

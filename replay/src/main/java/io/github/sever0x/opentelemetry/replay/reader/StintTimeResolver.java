package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import jakarta.annotation.Nullable;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Derives event time for the only DERIVED_TIME stream, {@code stints}.
 *
 * <p>A stint record carries no timestamp - only the lap it started on ({@code lap_start}). Its moment is
 * reconstructed by joining with {@code laps} on the driver number. The first stint starts at
 * {@code laps[lap_start].date_start}. A later stint starts at {@code laps[lap_start + 1].date_start}. In a
 * race {@code lap_start} is the in-lap and the lap after it the out-lap, so the new tyre goes on screen as
 * the car leaves the pit lane, not a lap before the stop. In practice and qualifying OpenF1 flags
 * {@code lap_start} itself as the out-lap, so there the tyre shows one lap late. When the lap after
 * {@code lap_start} is missing, the end of {@code lap_start} ({@code date_start + lap_duration}) stands in
 * for it; when that is missing too, the start of {@code lap_start} does.
 *
 * <p>{@code laps} is tiny, so it is loaded fully into a lookup map. The result is a small, time-sorted
 * list of {@link RawEvent}s that {@code Orchestrator} wraps in an {@code InMemoryTape} and feeds into the
 * same k-way merge as the TIMESERIES streams, so a tyre change comes alive on the timeline.
 */
@Component
public class StintTimeResolver {

	private final JsonReader jsonReader;

	public StintTimeResolver(JsonReader jsonReader) {
		this.jsonReader = jsonReader;
	}

	/**
	 * Builds the time-sorted stint events. A stint that joins no lap with a {@code date_start} (a lap
	 * recorded without one, or a missing {@code laps} stream) falls back to {@code sessionStart}, so it
	 * still merges sanely instead of crashing the broadcast.
	 */
	public List<RawEvent> resolve(ResolvedStream stints, @Nullable ResolvedStream laps, Instant sessionStart, long sessionKey, Instant runId) {
		Map<String, Map<Integer, Lap>> lapTable = loadLaps(laps);

		List<RawEvent> events = new ArrayList<>();
		for (String file : stints.files()) {
			try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
				lines.forEach(node -> {
					String driver = text(node, StreamType.STINTS.partitionKey().field());
					Instant time = deriveTime(lapTable, driver, intValue(node, "stint_number"), intValue(node, "lap_start"), sessionStart);
					events.add(RawEvent.of(sessionKey, runId, StreamType.STINTS, time, node));
				});
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		events.sort(Comparator.comparing(RawEvent::eventTime));
		return events;
	}

	private Instant deriveTime(Map<String, Map<Integer, Lap>> lapTable, @Nullable String driver,
			@Nullable Integer stintNumber, @Nullable Integer lapStart, Instant sessionStart) {
		if (driver == null || lapStart == null) {
			return sessionStart;
		}
		Map<Integer, Lap> driverLaps = lapTable.getOrDefault(driver, Map.of());
		Lap inLap = driverLaps.get(lapStart);
		if (stintNumber != null && stintNumber > 1) {
			Lap outLap = driverLaps.get(lapStart + 1);
			if (outLap != null) {
				return outLap.dateStart();
			}
			if (inLap != null && inLap.duration() != null) {
				return inLap.dateStart().plusMillis(Math.round(inLap.duration() * 1000));
			}
		}
		return inLap != null ? inLap.dateStart() : sessionStart;
	}

	/** {@code driver_number -> (lap_number -> lap)}; rows with a null {@code date_start} are skipped. */
	private Map<String, Map<Integer, Lap>> loadLaps(@Nullable ResolvedStream laps) {
		Map<String, Map<Integer, Lap>> lapTable = new HashMap<>();
		if (laps == null) {
			return lapTable;
		}
		String timestampField = laps.type().timestampField();
		String driverField = laps.type().partitionKey().field();
		for (String file : laps.files()) {
			try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
				lines.forEach(node -> {
					String driver = text(node, driverField);
					Integer lapNumber = intValue(node, "lap_number");
					Instant dateStart = instant(node, timestampField);
					if (driver != null && lapNumber != null && dateStart != null) {
						lapTable.computeIfAbsent(driver, k -> new HashMap<>()).put(lapNumber, new Lap(dateStart, doubleValue(node, "lap_duration")));
					}
				});
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		return lapTable;
	}

	@Nullable
	private String text(JsonNode node, String field) {
		JsonNode value = node.get(field);
		return value != null && !value.isNull() ? value.asString() : null;
	}

	@Nullable
	private Integer intValue(JsonNode node, String field) {
		JsonNode value = node.get(field);
		return value != null && !value.isNull() ? value.asInt() : null;
	}

	@Nullable
	private Double doubleValue(JsonNode node, String field) {
		JsonNode value = node.get(field);
		return value != null && value.isNumber() ? value.asDouble() : null;
	}

	@Nullable
	private Instant instant(JsonNode node, String field) {
		JsonNode value = node.get(field);
		return value != null && !value.isNull() ? OffsetDateTime.parse(value.asString()).toInstant() : null;
	}

	private record Lap(Instant dateStart, @Nullable Double duration) {
	}
}

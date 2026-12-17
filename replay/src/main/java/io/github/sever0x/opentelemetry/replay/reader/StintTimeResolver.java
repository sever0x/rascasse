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
 * <p>A stint record carries no timestamp - only a lap number, {@code lap_start}. A stint starts when the
 * driver starts the first lap on its tyre, so the new tyre goes on screen as the car leaves the pit lane.
 * That lap also goes into the envelope, as {@link RawEvent#stintFirstLap()}.
 *
 * <p>{@code lap_start} does not always name that lap. In most sessions it is the out-lap; in some races
 * (Monaco 2023 and 2026) it is the in-lap, and the out-lap is the one after it. {@code is_pit_out_lap} on
 * the driver's laps tells the two apart - see {@link #firstLap}.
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
		Map<String, Integer> previousFirstLap = new HashMap<>();

		List<RawEvent> events = new ArrayList<>();
		for (JsonNode node : stintsInOrder(stints)) {
			String driver = text(node, StreamType.STINTS.partitionKey().field());
			Integer lapStart = intValue(node, "lap_start");
			if (driver == null || lapStart == null) {
				events.add(RawEvent.ofStint(sessionKey, runId, sessionStart, node, lapStart));
				continue;
			}
			Map<Integer, Lap> driverLaps = lapTable.getOrDefault(driver, Map.of());
			Integer stintNumber = intValue(node, "stint_number");
			int firstLap = stintNumber != null && stintNumber > 1
					? firstLap(driverLaps, lapStart, previousFirstLap.get(driver))
					: lapStart;
			previousFirstLap.put(driver, firstLap);
			events.add(RawEvent.ofStint(sessionKey, runId, startOf(driverLaps, firstLap, sessionStart), node, firstLap));
		}
		events.sort(Comparator.comparing(RawEvent::eventTime));
		return events;
	}

	/** Every stint by its number, because the first lap of one depends on the first lap of the one before. */
	private List<JsonNode> stintsInOrder(ResolvedStream stints) {
		List<JsonNode> nodes = new ArrayList<>();
		for (String file : stints.files()) {
			try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
				lines.forEach(nodes::add);
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		nodes.sort(Comparator.comparing(node -> intValue(node, "stint_number"), Comparator.nullsFirst(Comparator.naturalOrder())));
		return nodes;
	}

	/**
	 * The first lap on the tyre of a stint after the first: {@code lapStart} or the lap after it, whichever
	 * is the out-lap. When a driver pits on two laps in a row both are, and one out-lap belongs to one
	 * stint, so {@code lapStart} is passed over if the previous stint began on it.
	 *
	 * <p>When neither is an out-lap the tyre was changed off the pit lane's record - under a red flag or
	 * before a restart - and {@code lapStart} stands. When the driver has no lap after {@code lapStart},
	 * the car came in and did not go out again, so the first lap is the one never driven.
	 */
	private static int firstLap(Map<Integer, Lap> driverLaps, int lapStart, @Nullable Integer previousFirstLap) {
		Lap named = driverLaps.get(lapStart);
		Lap next = driverLaps.get(lapStart + 1);
		boolean namedIsOutLap = named != null && named.outLap();
		boolean taken = previousFirstLap != null && previousFirstLap == lapStart;
		if (namedIsOutLap && !taken) {
			return lapStart;
		}
		if (next == null) {
			return named == null || namedIsOutLap ? lapStart : lapStart + 1;
		}
		return next.outLap() ? lapStart + 1 : lapStart;
	}

	/** The start of {@code lap}, else the end of the lap before it, else the start of that one. */
	private static Instant startOf(Map<Integer, Lap> driverLaps, int lap, Instant sessionStart) {
		Lap own = driverLaps.get(lap);
		Instant start = own == null ? null : own.dateStart();
		if (start != null) {
			return start;
		}
		Lap before = driverLaps.get(lap - 1);
		Instant startBefore = before == null ? null : before.dateStart();
		if (startBefore == null) {
			return sessionStart;
		}
		Double duration = before.duration();
		return duration == null ? startBefore : startBefore.plusMillis(Math.round(duration * 1000));
	}

	/** {@code driver_number -> (lap_number -> lap)}. */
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
					if (driver != null && lapNumber != null) {
						lapTable.computeIfAbsent(driver, k -> new HashMap<>()).put(lapNumber,
								new Lap(instant(node, timestampField), doubleValue(node, "lap_duration"), flag(node, "is_pit_out_lap")));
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

	private static boolean flag(JsonNode node, String field) {
		JsonNode value = node.get(field);
		return value != null && value.isBoolean() && value.booleanValue();
	}

	private record Lap(@Nullable Instant dateStart, @Nullable Double duration, boolean outLap) {
	}
}

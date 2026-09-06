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
 * Derives event time for the only DERIVED_TIME stream, {@code stints} (DESIGN-phase2-replay §7).
 *
 * <p>A stint record carries no timestamp - only the lap it started on ({@code lap_start}). Its moment is
 * reconstructed by joining with {@code laps}:
 * {@code eventTime = laps[driver_number == stint.driver_number AND lap_number == stint.lap_start].date_start}.
 * {@code laps} is tiny, so it is loaded fully into a lookup map. The result is a small, time-sorted list
 * of {@link RawEvent}s that {@code Orchestrator} wraps in an {@code InMemoryTape} and feeds into the same
 * k-way merge as the TIMESERIES streams, so a tyre change comes alive on the timeline.
 */
@Component
public class StintTimeResolver {

	private final JsonReader jsonReader;

	public StintTimeResolver(JsonReader jsonReader) {
		this.jsonReader = jsonReader;
	}

	/**
	 * Builds the time-sorted stint events. Stints whose lap has no {@code date_start} (the out-lap, or a
	 * missing/absent {@code laps} stream) fall back to {@code sessionStart} so they still merge sanely
	 * instead of crashing the broadcast.
	 */
	public List<RawEvent> resolve(ResolvedStream stints, @Nullable ResolvedStream laps, Instant sessionStart, long sessionKey, Instant runId) {
		Map<String, Map<Integer, Instant>> lapStarts = loadLapStarts(laps);

		List<RawEvent> events = new ArrayList<>();
		for (String file : stints.files()) {
			try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
				lines.forEach(node -> {
					String driver = text(node, StreamType.STINTS.partitionKey().field());
					Instant time = deriveTime(lapStarts, driver, intValue(node, "lap_start"), sessionStart);
					events.add(RawEvent.of(sessionKey, runId, StreamType.STINTS, time, node));
				});
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		events.sort(Comparator.comparing(RawEvent::eventTime));
		return events;
	}

	private Instant deriveTime(Map<String, Map<Integer, Instant>> lapStarts, @Nullable String driver, @Nullable Integer lapStart, Instant sessionStart) {
		if (driver != null && lapStart != null) {
			Instant time = lapStarts.getOrDefault(driver, Map.of()).get(lapStart);
			if (time != null) {
				return time;
			}
		}
		return sessionStart;
	}

	/** {@code driver_number -> (lap_number -> date_start)}; rows with a null {@code date_start} are skipped. */
	private Map<String, Map<Integer, Instant>> loadLapStarts(@Nullable ResolvedStream laps) {
		Map<String, Map<Integer, Instant>> lapStarts = new HashMap<>();
		if (laps == null) {
			return lapStarts;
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
						lapStarts.computeIfAbsent(driver, k -> new HashMap<>()).put(lapNumber, dateStart);
					}
				});
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		return lapStarts;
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
	private Instant instant(JsonNode node, String field) {
		JsonNode value = node.get(field);
		return value != null && !value.isNull() ? OffsetDateTime.parse(value.asString()).toInstant() : null;
	}
}

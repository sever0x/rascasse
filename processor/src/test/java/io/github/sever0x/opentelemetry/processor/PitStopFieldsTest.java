package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * OpenF1 has no record of a pit stop: its {@code pit} stream is empty in every session of the archive.
 * The row counts stops from the stint number instead, and marks the out-lap from the flag the lap
 * record carries for itself.
 */
class PitStopFieldsTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00.000Z");
	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	@Test
	void pitStopsCountsStintTransitions() {
		stints.pipeInput("16", RawEvents.stints(SESSION_KEY, RUN, 16, RUN.plusSeconds(1), 1, 1, 30, "MEDIUM", 0));
		stints.pipeInput("16", RawEvents.stints(SESSION_KEY, RUN, 16, RUN.plusSeconds(2500), 2, 30, 55, "HARD", 0));
		stints.pipeInput("16", RawEvents.stints(SESSION_KEY, RUN, 16, RUN.plusSeconds(4500), 3, 55, 78, "INTERMEDIATE", 0));

		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::pitStops)
				.containsExactly(0, 1, 2);
	}

	@Test
	void pitOutLapReflectsTheCurrentLapOnly() {
		// Monaco 2023, driver 1: lap 55 is the in-lap, lap 56 the out-lap on intermediates.
		List<JsonNode> archive = FixtureRace.read(SESSION_KEY, "laps");
		for (int lapNumber = 55; lapNumber <= 57; lapNumber++) {
			JsonNode lap = FixtureRace.lapOf(archive, 1, lapNumber).orElseThrow();
			laps.pipeInput("1", RawEvent.of(SESSION_KEY, RUN, StreamType.LAPS, startOf(lap), lap));
		}

		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::lapNumber, EnrichedRow::pitOutLap)
				.containsExactly(
						tuple(55, false),
						tuple(56, true),
						tuple(57, false));
	}

	@Test
	void driverElevenFivePitStopsMatchTheArchive() {
		// Monaco 2023, driver 11: six stints, so five stops - the most of the race.
		List<RawEvent> driverEleven = FixtureRace.events(SESSION_KEY, RUN, SESSION_START, false).stream()
				.filter(event -> event.type().equals(StreamType.LAPS.id()) || event.type().equals(StreamType.STINTS.id()))
				.filter(event -> Objects.equals(event.driverNumber(), 11))
				.toList();
		for (RawEvent event : driverEleven) {
			(event.type().equals(StreamType.LAPS.id()) ? laps : stints).pipeInput("11", event);
		}

		List<EnrichedRow> rows = leaderboard.readValuesToList();
		assertThat(rows.getLast().pitStops()).isEqualTo(5);
		assertThat(rows.stream().filter(row -> Boolean.TRUE.equals(row.pitOutLap())).map(EnrichedRow::lapNumber).distinct())
				.containsExactly(2, 35, 54, 58, 71);
	}

	private static Instant startOf(JsonNode lap) {
		return OffsetDateTime.parse(lap.get("date_start").asString()).toInstant();
	}
}

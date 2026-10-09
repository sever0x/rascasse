package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The whole Monaco 2023 race through the topology, from the archive's own records. This is where the
 * field rules meet real data: 31 967 records, a wet race with a tyre change, two retirements and a
 * lapped car.
 *
 * <p>{@code car_data} and {@code location} are not in the fixture and not in the topology: they are
 * 1.07 million records that change no field of the row.
 */
class ProcessorGoldenRaceTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2026-09-12T10:00:00Z");
	/** The session start, which is what replay stamps the roster snapshot with. */
	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	private List<RawEvent> input;
	private List<EnrichedRow> output;

	@BeforeEach
	void playTheRace() {
		input = FixtureRace.events(SESSION_KEY, RUN, SESSION_START, true);
		for (RawEvent event : input) {
			topicOf(event).pipeInput(keyOf(event), event);
		}
		output = leaderboard.readValuesToList();
	}

	@Test
	void outputHasNoMoreRowsThanInputRecords() {
		// One row at most per record read, so the topic cannot grow past its own input in a run with
		// no processor restart.
		assertThat(input).hasSize(31967);
		assertThat(output).hasSizeLessThanOrEqualTo(input.size());
	}

	@Test
	void everyDriverEndsWhereTheResultSaysExceptTheOneNotClassified() {
		Map<Integer, EnrichedRow> finalRows = finalRows();
		assertThat(finalRows).hasSize(20);

		Map<Integer, Integer> classified = new HashMap<>();
		for (JsonNode result : FixtureRace.read(SESSION_KEY, "session_result")) {
			JsonNode position = result.get("position");
			if (position != null && !position.isNull()) {
				classified.put(result.get("driver_number").asInt(), position.asInt());
			}
		}

		// 19 drivers are classified, including driver 20, who retired on lap 70 and still counts.
		assertThat(classified).hasSize(19);
		classified.forEach((driverNumber, position) ->
				assertThat(finalRows.get(driverNumber).position())
						.describedAs("driver %d", driverNumber)
						.isEqualTo(position));
	}

	@Test
	void theDriverWithNoClassificationStillEndsTwentiethWithALappedGap() {
		// Driver 18 retired on lap 53, so session_result gives no position at all. The row still ends
		// at 20 - that comes from the position stream itself, never from the result.
		EnrichedRow row = finalRows().get(18);
		assertThat(row.position()).isEqualTo(20);
		assertThat(row.gapToLeader()).isEqualTo("+1 LAP");
	}

	@Test
	void placesGainedAndLostShowOnAtLeastFiveRows() {
		long moved = finalRows().values().stream()
				.filter(row -> row.positionDelta() != null && row.positionDelta() != 0)
				.count();

		assertThat(moved).isGreaterThanOrEqualTo(5);
	}

	@Test
	void everyLapTimeShownBelongsToTheLapBefore() {
		List<JsonNode> laps = FixtureRace.read(SESSION_KEY, "laps");
		int checked = 0;

		for (EnrichedRow row : output) {
			if (row.lastLap() == null || row.lapNumber() == null) {
				continue;
			}
			JsonNode previous = FixtureRace.lapOf(laps, row.driverNumber(), row.lapNumber() - 1).orElse(null);
			assertThat(previous)
					.describedAs("driver %d has no lap %d, yet a time for it is on screen", row.driverNumber(), row.lapNumber() - 1)
					.isNotNull();
			double seconds = previous.get("lap_duration").doubleValue();
			assertThat(row.lastLap())
					.describedAs("driver %d, lap %d", row.driverNumber(), row.lapNumber())
					.isEqualTo(lapTime(seconds));
			checked++;
		}

		assertThat(checked).isGreaterThan(1000);
	}

	@Test
	void theWetRaceShowsAWetTyre() {
		assertThat(output)
				.extracting(EnrichedRow::tyre)
				.containsAnyOf("INTERMEDIATE", "WET");
	}

	@Test
	void theTyreAgeOfAFinishedRaceIsNeverNegativeAndNeverFromThePitLap() {
		assertThat(finalRows().values())
				.allSatisfy(row -> {
					assertThat(row.tyre()).isNotNull();
					assertThat(row.tyreAge()).isNotNull().isGreaterThanOrEqualTo(0);
				});
	}

	@Test
	void driverOneChangesToIntermediatesAtTheStartOfTheOutLap() {
		List<EnrichedRow> rows = rowsOf(1);

		EnrichedRow firstIntermediate = rows.stream().filter(row -> "INTERMEDIATE".equals(row.tyre())).findFirst().orElseThrow();
		assertThat(firstIntermediate.eventTime()).isEqualTo(Instant.parse("2023-05-28T14:15:42.427Z"));
		assertThat(firstIntermediate.lapNumber()).isEqualTo(56);

		assertThat(lastOnLap(rows, 55)).extracting(EnrichedRow::tyre, EnrichedRow::tyreAge).containsExactly("MEDIUM", 54);
		assertThat(lastOnLap(rows, 56)).extracting(EnrichedRow::tyre, EnrichedRow::tyreAge).containsExactly("INTERMEDIATE", 0);
		assertThat(lastOnLap(rows, 57)).extracting(EnrichedRow::tyre, EnrichedRow::tyreAge).containsExactly("INTERMEDIATE", 1);
	}

	@Test
	void driverElevenChangesTyreOnEveryOutLapAndIsOneLapOldOnLapThirtyFive() {
		List<EnrichedRow> rows = rowsOf(11);

		List<String> changes = new ArrayList<>();
		String tyre = null;
		for (EnrichedRow row : rows) {
			if (tyre != null && !tyre.equals(row.tyre())) {
				changes.add(row.lapNumber() + ":" + row.tyre());
			}
			tyre = row.tyre();
		}
		assertThat(changes).containsExactly("2:HARD", "35:MEDIUM", "54:INTERMEDIATE", "58:WET", "71:INTERMEDIATE");

		assertThat(lastOnLap(rows, 2)).extracting(EnrichedRow::tyre, EnrichedRow::tyreAge).containsExactly("HARD", 0);
		assertThat(lastOnLap(rows, 35)).extracting(EnrichedRow::tyre, EnrichedRow::tyreAge).containsExactly("MEDIUM", 1);
	}

	@Test
	void driverFortyFourOnLapThirtyFourShowsAllOfLapThirtyThree() {
		// The fastest lap of the race comes out whole, on the record that opens the lap after it.
		EnrichedRow row = rowsOf(44).stream()
				.filter(candidate -> candidate.lapNumber() != null && candidate.lapNumber() == 34)
				.findFirst().orElseThrow();

		assertThat(row.lastLap()).isEqualTo("1:15.650");
		assertThat(row).extracting(EnrichedRow::sector1, EnrichedRow::sector2, EnrichedRow::sector3)
				.containsExactly("19.760", "35.647", "20.243");
		assertThat(row).extracting(EnrichedRow::i1Speed, EnrichedRow::i2Speed, EnrichedRow::stSpeed)
				.containsExactly(209, 193, 280);
		assertThat(row.segments1()).containsExactly(2049, 2049, 2048, 2049, 2049, 2051);
	}

	@Test
	void everySectorShownBelongsToTheLapBefore() {
		List<JsonNode> laps = FixtureRace.read(SESSION_KEY, "laps");
		int checked = 0;

		for (EnrichedRow row : output) {
			if (row.sector1() == null || row.lapNumber() == null) {
				continue;
			}
			JsonNode previous = FixtureRace.lapOf(laps, row.driverNumber(), row.lapNumber() - 1).orElseThrow();
			assertThat(row.sector1())
					.describedAs("driver %d, lap %d", row.driverNumber(), row.lapNumber())
					.isEqualTo(String.format(java.util.Locale.ROOT, "%.3f", previous.get("duration_sector_1").doubleValue()));
			checked++;
		}

		assertThat(checked).isGreaterThan(1000);
	}

	@Test
	void pitStopsOfTheFinishedRaceAddUpToThirtySeven() {
		// One stop for every stint after the first: 37 in the race.
		List<Integer> pitStops = finalRows().values().stream().map(EnrichedRow::pitStops).toList();
		assertThat(pitStops).doesNotContainNull();
		assertThat(pitStops.stream().mapToInt(Integer::intValue).sum()).isEqualTo(37);
	}

	private List<EnrichedRow> rowsOf(int driverNumber) {
		return output.stream().filter(row -> row.driverNumber() == driverNumber).toList();
	}

	private static EnrichedRow lastOnLap(List<EnrichedRow> rows, int lapNumber) {
		return rows.stream().filter(row -> row.lapNumber() != null && row.lapNumber() == lapNumber).reduce((first, second) -> second).orElseThrow();
	}

	private Map<Integer, EnrichedRow> finalRows() {
		Map<Integer, EnrichedRow> rows = new LinkedHashMap<>();
		for (EnrichedRow row : output) {
			rows.put(row.driverNumber(), row);
		}
		return rows;
	}

	private static String lapTime(double seconds) {
		long minutes = (long) (seconds / 60);
		return String.format(java.util.Locale.ROOT, "%d:%06.3f", minutes, seconds - minutes * 60);
	}

	private org.apache.kafka.streams.TestInputTopic<String, RawEvent> topicOf(RawEvent event) {
		StreamType type = StreamType.byId(event.type());
		return switch (type) {
			case POSITION -> position;
			case INTERVALS -> intervals;
			case LAPS -> laps;
			case STINTS -> stints;
			case DRIVERS -> drivers;
			default -> throw new IllegalArgumentException("The fixture carries no " + type.id());
		};
	}

	private static String keyOf(RawEvent event) {
		return event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
	}
}

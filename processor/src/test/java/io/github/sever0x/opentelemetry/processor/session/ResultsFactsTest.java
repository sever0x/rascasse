package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.DriverStanding;
import io.github.sever0x.opentelemetry.event.GridRow;
import io.github.sever0x.opentelemetry.event.ResultRow;
import io.github.sever0x.opentelemetry.event.ResultStatus;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.TeamStanding;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** The results fold against the classification, grid and standings of Monaco 2023. */
class ResultsFactsTest {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();
	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");
	private static final Instant END = Instant.parse("2023-05-28T14:57:10.585Z");

	private static SessionResults fold(long sessionKey, StreamType... types) {
		SessionResults results = ResultsFacts.empty(sessionKey, RUN, END);
		for (StreamType type : types) {
			for (JsonNode record : SessionFixtures.read(sessionKey, type.id())) {
				results = ResultsFacts.apply(results, type, record);
			}
		}
		return results;
	}

	private static ResultRow row(SessionResults results, int driver) {
		assertThat(results.classification()).as("row of driver %d", driver).extracting(ResultRow::driverNumber).contains(driver);
		return results.classification().stream().filter(row -> row.driverNumber() == driver).findFirst().orElseThrow();
	}

	@Test
	void raceGapFormatsLappedCarsAsPlusNLaps() {
		SessionResults race = fold(9094, StreamType.SESSION_RESULT);

		assertThat(race.classification()).hasSize(20);
		assertThat(race.classification().getFirst()).isEqualTo(
				new ResultRow(1, 1, 78, "1:48:51.980", null, 25.0, null, null, null, ResultStatus.CLASSIFIED));
		assertThat(row(race, 14).gap()).isEqualTo("+27.921");
		assertThat(row(race, 14).time()).isEqualTo("1:49:19.901");
		assertThat(row(race, 4).gap()).isEqualTo("+1 LAP");
		assertThat(row(race, 2).gap()).isEqualTo("+2 LAPS");
		assertThat(row(race, 4).time()).isNull();
	}

	@Test
	void retirementsKeepTheirPlaceOrNone() {
		SessionResults race = fold(9094, StreamType.SESSION_RESULT);

		assertThat(row(race, 20)).isEqualTo(new ResultRow(19, 20, 70, null, null, 0.0, null, null, null, ResultStatus.DNF));
		assertThat(row(race, 18)).isEqualTo(new ResultRow(null, 18, 53, null, null, 0.0, null, null, null, ResultStatus.DNF));
		assertThat(race.classification().getLast().driverNumber()).as("no place sorts last").isEqualTo(18);
		assertThat(race.classification()).extracting(ResultRow::status).filteredOn(status -> status != ResultStatus.CLASSIFIED).hasSize(2);
	}

	@Test
	void qualifyingDurationBecomesQ1Q2Q3Array() {
		SessionResults qualifying = fold(9090, StreamType.SESSION_RESULT, StreamType.STARTING_GRID);

		assertThat(row(qualifying, 1)).isEqualTo(
				new ResultRow(1, 1, 30, null, null, null, "1:12.386", "1:11.908", "1:11.365", ResultStatus.CLASSIFIED));
		assertThat(row(qualifying, 11)).isEqualTo(
				new ResultRow(20, 11, 4, null, null, null, "1:13.850", null, null, ResultStatus.CLASSIFIED));
		assertThat(qualifying.classification()).extracting(ResultRow::driverNumber)
				.containsExactly(1, 14, 16, 31, 55, 44, 10, 63, 22, 4, 81, 21, 23, 18, 77, 2, 20, 27, 24, 11);
		assertThat(qualifying.grid()).hasSize(20);
		assertThat(qualifying.grid().getFirst()).isEqualTo(new GridRow(1, 1, "1:11.365"));
		assertThat(qualifying.grid().get(1)).isEqualTo(new GridRow(2, 14, "1:11.449"));
	}

	@Test
	void practiceTimeIsTheBestLap() {
		SessionResults practice = fold(9087, StreamType.SESSION_RESULT);

		assertThat(practice.classification()).first().isEqualTo(
				new ResultRow(1, 55, 26, "1:13.372", null, null, null, null, null, ResultStatus.CLASSIFIED));
		assertThat(row(practice, 14).gap()).isEqualTo("+0.338");
	}

	@Test
	void championshipRowsCarryStartAndCurrentPoints() {
		SessionResults race = fold(9094, StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_TEAMS);

		assertThat(race.drivers()).hasSize(20);
		assertThat(race.drivers().getFirst()).isEqualTo(new DriverStanding(1, 1, 1, 144.0, 119.0));
		assertThat(race.drivers()).extracting(DriverStanding::position).isSorted();
		assertThat(race.teams()).hasSize(10);
		assertThat(race.teams().getFirst()).isEqualTo(new TeamStanding("Red Bull Racing", 1, 1, 249.0, 224.0));
	}

	@Test
	void aRepeatedRecordReplacesItsRowAndAnUnreadableOneChangesNothing() {
		SessionResults once = fold(9094, StreamType.SESSION_RESULT, StreamType.CHAMPIONSHIP_TEAMS);
		SessionResults again = once;
		for (JsonNode record : SessionFixtures.read(9094, "session_result")) {
			again = ResultsFacts.apply(again, StreamType.SESSION_RESULT, record);
		}
		assertThat(again).isEqualTo(once);

		assertThat(ResultsFacts.apply(once, StreamType.SESSION_RESULT, MAPPER.readTree("{\"position\":\"x\"}"))).isEqualTo(once);
		assertThat(ResultsFacts.apply(once, StreamType.CHAMPIONSHIP_TEAMS, MAPPER.readTree("{}"))).isEqualTo(once);
		assertThat(ResultsFacts.apply(once, StreamType.LAPS, MAPPER.readTree("{\"driver_number\":1}"))).isEqualTo(once);
		assertThat(ResultsFacts.apply(once, StreamType.SESSION_RESULT, MAPPER.readTree("[]"))).isEqualTo(once);
	}
}

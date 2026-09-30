package io.github.sever0x.opentelemetry.event;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static io.github.sever0x.opentelemetry.event.ContractJson.MAPPER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The wire shape of {@code session.results} for a race and for qualifying, against the golden files. */
class SessionResultsSerdeTest {

	private static final Instant RUN_ID = Instant.parse("2026-09-11T10:00:00.123Z");

	@Test
	void roundTripsARaceResult() {
		SessionResults results = new SessionResults(9094, RUN_ID, 50, Instant.parse("2023-05-28T14:57:10.585Z"),
				List.of(
						raceRow(1, 1, 78, "1:48:51.980", null, 25.0, ResultStatus.CLASSIFIED),
						raceRow(2, 14, 78, null, "+27.921", 18.0, ResultStatus.CLASSIFIED),
						raceRow(9, 4, 77, null, "+1 LAP", 2.0, ResultStatus.CLASSIFIED),
						raceRow(19, 20, 70, null, null, 0.0, ResultStatus.DNF),
						raceRow(null, 18, 53, null, null, 0.0, ResultStatus.DNF)),
				List.of(),
				List.of(new DriverStanding(1, 1, 1, 144.0, 119.0)),
				List.of(new TeamStanding("Red Bull Racing", 1, 1, 249.0, 224.0)));

		SessionResults read = MAPPER.readValue(MAPPER.writeValueAsString(results), SessionResults.class);

		assertThat(read).isEqualTo(results);
		assertThat(read.classification().get(2).gap()).isEqualTo("+1 LAP");
		assertThat(read.classification().get(4).position()).isNull();
		ContractJson.assertMatchesGolden(results, "session-results-race.json");
	}

	@Test
	void roundTripsAQualifyingResult() {
		SessionResults results = new SessionResults(9090, RUN_ID, 40, Instant.parse("2023-05-27T15:14:01.772Z"),
				List.of(
						new ResultRow(1, 1, 30, null, null, null, "1:12.386", "1:11.908", "1:11.365",
								ResultStatus.CLASSIFIED),
						new ResultRow(20, 11, 4, null, null, null, "1:13.850", null, null,
								ResultStatus.CLASSIFIED)),
				List.of(new GridRow(1, 1, "1:11.365"), new GridRow(2, 14, "1:11.449")),
				List.of(),
				List.of());

		SessionResults read = MAPPER.readValue(MAPPER.writeValueAsString(results), SessionResults.class);

		assertThat(read).isEqualTo(results);
		assertThat(read.classification()).allSatisfy(row -> assertThat(row.points()).isNull());
		assertThat(read.classification().get(1).q2()).isNull();
		ContractJson.assertMatchesGolden(results, "session-results-qualifying.json");
	}

	@Test
	void constructorRejectsANullRunIdOrEventTime() {
		assertThatThrownBy(() -> new SessionResults(9094, null, 1, Instant.EPOCH,
				List.of(), List.of(), List.of(), List.of()))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");

		assertThatThrownBy(() -> new SessionResults(9094, RUN_ID, 1, null,
				List.of(), List.of(), List.of(), List.of()))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("eventTime");
	}

	private static ResultRow raceRow(Integer position, int driverNumber, int laps, String time, String gap,
			double points, ResultStatus status) {
		return new ResultRow(position, driverNumber, laps, time, gap, points, null, null, null, status);
	}
}

package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.DriverStanding;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.ResultRow;
import io.github.sever0x.opentelemetry.event.ResultStatus;
import io.github.sever0x.opentelemetry.event.SessionResults;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.EnumSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The results branch: replay sends the classification, the grid and the standings only once the
 * timeline has run out, and each of those records writes the whole {@link SessionResults} again.
 */
class ResultsProcessorTest {

	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");
	private static final Instant RACE_START = Instant.parse("2023-05-28T13:00:00Z");
	private static final Instant RACE_END = Instant.parse("2023-05-28T14:57:10.585Z");

	@Test
	void resultsAppearOnlyAfterAnAfterTimelineRecordArrives() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(FixtureRace.events(9094, RUN, RACE_START, EnumSet.of(StreamType.DRIVERS, StreamType.POSITION,
					StreamType.LAPS, StreamType.STINTS, StreamType.RACE_CONTROL, StreamType.WEATHER)));
			assertThat(driver.results()).isEmpty();

			driver.pipe(FixtureRace.afterTimeline(9094, RUN, RACE_END).getFirst());
			List<SessionResults> results = driver.results();
			assertThat(results).hasSize(1);
			assertThat(results.getFirst().classification()).hasSize(1);
			assertThat(results.getFirst().version()).isEqualTo(1);
			assertThat(results.getFirst().eventTime()).isEqualTo(RACE_END);
		}
	}

	@Test
	void raceResultsMatchTheArchive() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			List<RawEvent> after = FixtureRace.afterTimeline(9094, RUN, RACE_END);
			driver.pipeAll(after);
			List<SessionResults> results = driver.results();

			assertThat(results).hasSize(after.size());
			assertThat(results).extracting(SessionResults::version).isSorted().doesNotHaveDuplicates();
			SessionResults last = results.getLast();
			assertThat(last.sessionKey()).isEqualTo(9094);
			assertThat(last.runId()).isEqualTo(RUN);
			assertThat(last.version()).isEqualTo(50);
			assertThat(last.classification()).hasSize(20);
			ResultRow winner = last.classification().getFirst();
			assertThat(winner.driverNumber()).isEqualTo(1);
			assertThat(winner.position()).isEqualTo(1);
			assertThat(winner.points()).isEqualTo(25.0);
			assertThat(last.classification()).filteredOn(row -> row.driverNumber() == 18)
					.singleElement().extracting(ResultRow::position, ResultRow::status).containsExactly(null, ResultStatus.DNF);
			assertThat(last.drivers()).hasSize(20);
			assertThat(last.drivers()).filteredOn(row -> row.driverNumber() == 1).singleElement()
					.extracting(DriverStanding::points, DriverStanding::pointsStart).containsExactly(144.0, 119.0);
			assertThat(last.teams()).hasSize(10);
			assertThat(last.grid()).isEmpty();
		}
	}

	@Test
	void qualifyingResultsCarryQ1Q2Q3() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(FixtureRace.afterTimeline(9090, RUN, Instant.parse("2023-05-27T15:11:00.121Z")));
			List<SessionResults> results = driver.results();
			assertThat(results).isNotEmpty();
			SessionResults last = results.getLast();

			ResultRow pole = last.classification().getFirst();
			assertThat(pole.driverNumber()).isEqualTo(1);
			assertThat(pole.q1()).isEqualTo("1:12.386");
			assertThat(pole.q2()).isEqualTo("1:11.908");
			assertThat(pole.q3()).isEqualTo("1:11.365");
			assertThat(pole.points()).isNull();
			assertThat(last.grid()).hasSize(20);
		}
	}

	@Test
	void aRepeatOfTheSameRecordSendsTheResultsAgainAtTheSameVersion() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			RawEvent winner = FixtureRace.afterTimeline(9094, RUN, RACE_END).getFirst();
			driver.pipe(winner);
			driver.pipe(winner);

			List<SessionResults> results = driver.results();
			assertThat(results).hasSize(2);
			assertThat(results.get(1)).isEqualTo(results.get(0));
		}
	}

	@Test
	void aNewRunStartsTheResultsAfreshAndAnOlderRunIsDropped() {
		Instant newer = RUN.plusSeconds(60);
		try (ProcessorDriver driver = new ProcessorDriver()) {
			List<RawEvent> after = FixtureRace.afterTimeline(9094, RUN, RACE_END);
			driver.pipe(after.get(0));
			driver.pipe(after.get(1));
			driver.results();

			RawEvent third = after.get(2);
			driver.pipe(new RawEvent(third.sessionKey(), newer, null, third.type(), third.eventTime(), third.payload(), null, null));
			List<SessionResults> afterRestart = driver.results();
			assertThat(afterRestart).hasSize(1);
			SessionResults fresh = afterRestart.getFirst();
			assertThat(fresh.runId()).isEqualTo(newer);
			assertThat(fresh.version()).isEqualTo(1);
			assertThat(fresh.classification()).hasSize(1);

			driver.pipe(after.get(3));
			assertThat(driver.results()).isEmpty();
		}
	}
}

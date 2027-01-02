package io.github.sever0x.rascasse.processor;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.event.BestLap;
import io.github.sever0x.rascasse.event.BestSector;
import io.github.sever0x.rascasse.event.DriverSessionFacts;
import io.github.sever0x.rascasse.event.PartClock;
import io.github.sever0x.rascasse.event.RawEvent;
import io.github.sever0x.rascasse.event.SessionPhase;
import io.github.sever0x.rascasse.event.SessionState;
import io.github.sever0x.rascasse.event.TrackFlag;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * The session branch of the topology on whole sessions of Monaco 2023: race control, weather and laps
 * in, one {@link SessionState} per record out, on {@code session.state} under the session key.
 */
class SessionProcessorGoldenTest {

	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");
	private static final Map<Long, String> SESSION_NAMES = Map.of(9087L, "Practice 1", 9090L, "Qualifying", 9094L, "Race");
	private static final Set<StreamType> SESSION_STREAMS = EnumSet.of(StreamType.RACE_CONTROL, StreamType.WEATHER, StreamType.LAPS);
	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	/** One input record and the state the topology wrote for it, if any. */
	private record Step(RawEvent input, List<TestRecord<String, SessionState>> output) {
	}

	private static List<Step> play(long sessionKey, Instant sessionStart) {
		List<Step> steps = new ArrayList<>();
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(session(sessionKey, sessionStart, 2023, SESSION_NAMES.get(sessionKey)));
			for (RawEvent event : FixtureRace.events(sessionKey, RUN, sessionStart, SESSION_STREAMS)) {
				driver.pipe(event);
				steps.add(new Step(event, driver.states()));
			}
		}
		return steps;
	}

	private static SessionState last(List<Step> steps) {
		return stateAt(steps, Instant.MAX);
	}

	/** The last state written for a record no later than {@code until}. */
	private static SessionState stateAt(List<Step> steps, Instant until) {
		SessionState state = null;
		for (Step step : steps) {
			if (step.input().eventTime().isAfter(until)) {
				break;
			}
			if (!step.output().isEmpty()) {
				state = step.output().getLast().value();
			}
		}
		assertThat(state).as("state at %s", until).isNotNull();
		return state;
	}

	private static DriverSessionFacts driver(SessionState state, int driverNumber) {
		assertThat(state.drivers()).as("facts of driver %d", driverNumber).containsKey(driverNumber);
		return state.drivers().get(driverNumber);
	}

	@Test
	void finalTrackFlagIsChequered() {
		List<Step> race = play(9094, Instant.parse("2023-05-28T13:00:00Z"));

		assertThat(last(race).trackFlag()).isEqualTo(TrackFlag.CHEQUERED);
		assertThat(last(race).phase()).isEqualTo(SessionPhase.FINISHED);
		assertThat(stateAt(race, Instant.parse("2023-05-28T13:03:05Z")).trackFlag()).isEqualTo(TrackFlag.GREEN);
		assertThat(stateAt(race, Instant.parse("2023-05-28T14:51:58Z")).trackFlag()).isEqualTo(TrackFlag.CHEQUERED);
		assertThat(stateAt(race, Instant.parse("2023-05-28T14:51:57Z")).trackFlag()).isNotEqualTo(TrackFlag.CHEQUERED);
	}

	@Test
	void sessionBestMatchesDriverFortyFourLapThirtyThree() {
		SessionState race = last(play(9094, Instant.parse("2023-05-28T13:00:00Z")));

		assertThat(race.sessionKey()).isEqualTo(9094);
		assertThat(race.runId()).isEqualTo(RUN);
		assertThat(race.sessionBest()).isEqualTo(new BestLap(44, 33, "1:15.650"));
		assertThat(race.sessionBestSectors()).containsExactly(
				new BestSector(1, 16, "19.730"), new BestSector(2, 10, "35.628"), new BestSector(3, 16, "20.059"));
		assertThat(race.drivers().values()).extracting(DriverSessionFacts::gapToFastest).containsOnlyNulls();
		// Rain from 14:12:43.946 to 14:38:43.949.
		assertThat(race.weather()).isNotNull();
		assertThat(race.weather().rainfall()).isFalse();
	}

	@Test
	void bestByPartMatchesSessionResultOnFixture9090() {
		SessionState qualifying = last(play(9090, Instant.parse("2023-05-27T14:00:00Z")));

		int matched = 0;
		for (JsonNode result : FixtureRace.read(9090, "session_result")) {
			int driverNumber = result.get("driver_number").asInt();
			Map<Integer, BestLap> byPart = driver(qualifying, driverNumber).bestByPart();
			for (int part = 1; part <= 3; part++) {
				JsonNode duration = result.get("duration").get(part - 1);
				BestLap best = byPart.get(part);
				if (duration.isNull()) {
					assertThat(best).as("driver %d Q%d", driverNumber, part).isNull();
				} else {
					assertThat(best).as("driver %d Q%d", driverNumber, part).isNotNull();
					assertThat(best.time()).as("driver %d Q%d", driverNumber, part).isEqualTo(lapText(duration.doubleValue()));
				}
				matched++;
			}
		}
		assertThat(matched).isEqualTo(60);
		assertThat(qualifying.sessionBest()).isEqualTo(new BestLap(1, 29, "1:11.365"));
		assertThat(driver(qualifying, 11).bestByPart()).containsExactly(Map.entry(1, new BestLap(11, 2, "1:13.850")));
	}

	@Test
	void qualifyingPartClockMatchesTheArchive() {
		List<Step> qualifying = play(9090, Instant.parse("2023-05-27T14:00:00Z"));

		assertThat(stateAt(qualifying, Instant.parse("2023-05-27T14:00:01Z")).partClock())
				.isEqualTo(new PartClock(1080, 1080, Instant.parse("2023-05-27T14:00:00.092Z")));
		PartClock stopped = stateAt(qualifying, Instant.parse("2023-05-27T14:06:50Z")).partClock();
		assertThat(stopped.runningSince()).isNull();
		assertThat(stopped.remainingSeconds()).isCloseTo(671.067, within(0.001));

		PartClock resumed = stateAt(qualifying, Instant.parse("2023-05-27T14:17:01Z")).partClock();
		Instant zero = resumed.runningSince().plusMillis(Math.round(resumed.remainingSeconds() * 1000));
		assertThat(Duration.between(zero, Instant.parse("2023-05-27T14:28:12Z")).abs()).isLessThanOrEqualTo(Duration.ofSeconds(1));
		assertThat(stateAt(qualifying, Instant.parse("2023-05-27T14:28:13Z")).partClock()).isEqualTo(new PartClock(1080, 0, null));

		SessionState q2 = stateAt(qualifying, Instant.parse("2023-05-27T14:40:00Z"));
		assertThat(q2.qualifyingPart()).isEqualTo(2);
		assertThat(q2.knockoutFrom()).isEqualTo(11);
		assertThat(q2.eliminatedFrom()).isEqualTo(16);
		assertThat(stateAt(qualifying, Instant.parse("2023-05-27T14:06:51Z")).trackFlag()).isEqualTo(TrackFlag.RED);
	}

	/** Race control is read first here, as it can be on a broker: the two are different topics. */
	@Test
	void aSessionsRecordAfterTheStartOfThePartMovesTheVersionOnce() {
		Instant start = Instant.parse("2023-05-27T14:00:00Z");
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(partStarted(start));
			SessionState byDefault = lastOf(driver.stateValues());
			assertThat(byDefault.knockoutFrom()).as("the latest regulation").isEqualTo(17);

			driver.pipe(session(9090, start, 2023, "Sprint Qualifying"));
			driver.pipe(session(9090, start, 2023, "Sprint Qualifying"));

			assertThat(driver.stateValues()).hasSize(2).allSatisfy(state -> {
				assertThat(state.version()).isEqualTo(byDefault.version() + 1);
				assertThat(state.partClock()).isEqualTo(new PartClock(720, 720, start));
				assertThat(state.knockoutFrom()).isEqualTo(16);
			});
		}
	}

	@Test
	@ExtendWith(OutputCaptureExtension.class)
	void aQualifyingWithNoRulesIsWarnedAboutOnceAndARaceNever(CapturedOutput output) {
		Instant start = Instant.parse("2023-05-27T14:00:00Z");
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(session(9094, start, 2023, "Race"));
			driver.pipe(raceControl(start, "YELLOW", 4));
			assertThat(output).doesNotContain("No qualifying rules");

			driver.pipe(session(9090, start, 2023, "Shootout"));
			driver.pipe(partStarted(start));
			driver.pipe(partStarted(start.plusSeconds(1)));
			driver.pipe(session(9090, start, 2023, "Shootout"));
		}
		assertThat(output).containsOnlyOnce("No qualifying rules for session 9090 'Shootout' of 2023");
	}

	@Test
	void aSessionsRecordAloneWritesNothingAndOneWithoutAYearIsDropped() {
		Instant start = Instant.parse("2023-05-27T14:00:00Z");
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(RawEvent.of(9090, RUN, StreamType.SESSIONS, start, MAPPER.createObjectNode().put("session_name", "Qualifying")));
			driver.pipe(session(9090, start, 2023, "Qualifying"));
			assertThat(driver.stateValues()).isEmpty();

			driver.pipe(partStarted(start));
			assertThat(lastOf(driver.stateValues()).knockoutFrom()).isEqualTo(16);
		}
	}

	@Test
	void practiceGapsAreToTheFastestLap() {
		SessionState practice = last(play(9087, Instant.parse("2023-05-26T11:30:00Z")));

		assertThat(practice.sessionBest()).isEqualTo(new BestLap(55, 24, "1:13.372"));
		assertThat(driver(practice, 55).gapToFastest()).isNull();
		assertThat(driver(practice, 14).gapToFastest()).isEqualTo("+0.338");
		assertThat(driver(practice, 44).gapToFastest()).isEqualTo("+0.663");
	}

	@Test
	void versionGrowsByOneOnlyWhenAContractFieldChanges() {
		List<Step> race = play(9094, Instant.parse("2023-05-28T13:00:00Z"));

		SessionState before = null;
		int records = 0;
		for (Step step : race) {
			records++;
			assertThat(step.output()).as("states written for one record").hasSizeLessThanOrEqualTo(1);
			if (step.output().isEmpty()) {
				continue;
			}
			assertThat(step.output().getFirst().key()).isEqualTo("9094");
			SessionState state = step.output().getFirst().value();
			if (before != null) {
				if (state.version() == before.version()) {
					assertThat(state).as("re-sent at version %d", state.version()).isEqualTo(before);
				} else {
					assertThat(state.version()).isEqualTo(before.version() + 1);
					assertThat(contract(state)).as("version %d", state.version()).isNotEqualTo(contract(before));
					assertThat(state.eventTime()).isEqualTo(step.input().eventTime());
				}
			}
			before = state;
		}
		assertThat(records).isEqualTo(244 + 176 + 1516);
		assertThat(before).as("the last state written").isNotNull();
		assertThat(before.version()).isLessThan(records);
	}

	@Test
	void twoRaceControlRecordsInOneSecondAreBothApplied() {
		Instant at = Instant.parse("2023-05-28T13:10:00Z");
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(raceControl(at, "YELLOW", 4));
			driver.pipe(raceControl(at, "YELLOW", 7));
			assertThat(lastOf(driver.stateValues()).yellowSectors()).containsExactly(4, 7);

			driver.pipe(raceControl(at.minusSeconds(1), "CLEAR", 4));
			assertThat(lastOf(driver.stateValues()).yellowSectors()).as("an older record is refused").containsExactly(4, 7);
		}
	}

	@Test
	void anOlderWeatherRecordIsRefusedAndTheStateIsSentAgainUnchanged() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(weather(Instant.parse("2023-05-28T13:10:00Z"), 1));
			driver.pipe(weather(Instant.parse("2023-05-28T13:09:00Z"), 0));
			driver.pipe(weather(Instant.parse("2023-05-28T13:10:00Z"), 0));
			List<SessionState> states = driver.stateValues();

			assertThat(states).hasSize(3);
			assertThat(states).extracting(SessionState::version).containsOnly(1L);
			assertThat(states).extracting(state -> state.weather().rainfall()).containsOnly(true);
		}
	}

	@Test
	void aNewRunStartsTheSessionAfreshAndAnOlderRunIsDropped() {
		Instant newer = RUN.plusSeconds(60);
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(raceControl(Instant.parse("2023-05-28T13:10:00Z"), "YELLOW", 4));
			driver.pipe(lap(RUN, 44, 1, "2023-05-28T13:03:03Z", 90.0));
			driver.pipe(lap(RUN, 44, 2, "2023-05-28T13:04:33Z", 80.0));
			SessionState first = lastOf(driver.stateValues());
			assertThat(first.sessionBest()).isEqualTo(new BestLap(44, 1, "1:30.000"));

			RawEvent restart = weather(Instant.parse("2023-05-28T12:00:00Z"), 0);
			driver.pipe(new RawEvent(restart.sessionKey(), newer, null, restart.type(), restart.eventTime(), restart.payload(), null, null));
			SessionState reset = lastOf(driver.stateValues());
			assertThat(reset.runId()).isEqualTo(newer);
			assertThat(reset.version()).isEqualTo(1);
			assertThat(reset.yellowSectors()).isEmpty();
			assertThat(reset.sessionBest()).isNull();

			// The driver's history went with the old run: lap 3 of the new run opens nothing.
			driver.pipe(lap(newer, 44, 3, "2023-05-28T13:05:53Z", 70.0));
			assertThat(driver.stateValues()).extracting(SessionState::sessionBest).containsOnlyNulls();

			driver.pipe(raceControl(Instant.parse("2023-05-28T13:20:00Z"), "YELLOW", 9));
			assertThat(driver.stateValues()).as("a record of the older run writes nothing").isEmpty();
		}
	}

	@Test
	void aRecordThisBuildCannotReadIsDroppedWithoutStoppingTheStream() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(new RawEvent(9094, RUN, null, "race_control", null, MAPPER.createObjectNode(), null, null));
			driver.pipe(new RawEvent(9094, RUN, null, "race_control", Instant.parse("2023-05-28T13:10:00Z"), null, null, null));
			ObjectNode noNumber = MAPPER.createObjectNode();
			noNumber.put("lap_number", "one");
			driver.pipe(RawEvent.of(9094, RUN, StreamType.LAPS, Instant.parse("2023-05-28T13:10:00Z"), noNumber));
			driver.pipe(raceControl(Instant.parse("2023-05-28T13:10:00Z"), "YELLOW", 4));

			assertThat(driver.stateValues()).extracting(SessionState::yellowSectors).containsExactly(List.of(4));
		}
	}

	private static SessionState lastOf(List<SessionState> states) {
		assertThat(states).as("states written").isNotEmpty();
		return states.getLast();
	}

	/** A state with its header blanked, so two states compare on the contract fields alone. */
	private static SessionState contract(SessionState state) {
		return new SessionState(state.sessionKey(), state.runId(), 0, Instant.EPOCH, state.phase(), state.qualifyingPart(),
				state.partClock(), state.knockoutFrom(), state.eliminatedFrom(), state.trackFlag(), state.yellowSectors(),
				state.drsEnabled(), state.weather(), state.sessionBest(), state.sessionBestSectors(), new TreeMap<>(state.drivers()),
				state.standingsBefore());
	}

	private static String lapText(double seconds) {
		long millis = Math.round(seconds * 1000);
		return String.format("%d:%02d.%03d", millis / 60_000, millis / 1000 % 60, millis % 1000);
	}

	private static RawEvent session(long sessionKey, Instant start, int year, String name) {
		return RawEvent.of(sessionKey, RUN, StreamType.SESSIONS, start, MAPPER.createObjectNode().put("year", year).put("session_name", name));
	}

	private static RawEvent partStarted(Instant at) {
		return RawEvent.of(9090, RUN, StreamType.RACE_CONTROL, at, MAPPER.createObjectNode().put("category", "SessionStatus")
				.put("message", "SESSION STARTED").put("qualifying_phase", 1));
	}

	private static RawEvent raceControl(Instant at, String flag, int sector) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("session_key", 9094);
		payload.put("date", at.toString());
		payload.put("category", "Flag");
		payload.put("flag", flag);
		payload.put("scope", "Sector");
		payload.put("sector", sector);
		payload.put("lap_number", 5);
		payload.put("message", flag + " IN TRACK SECTOR " + sector);
		return RawEvent.of(9094, RUN, StreamType.RACE_CONTROL, at, payload);
	}

	private static RawEvent weather(Instant at, int rainfall) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("session_key", 9094);
		payload.put("date", at.toString());
		payload.put("air_temperature", 20.5);
		payload.put("rainfall", rainfall);
		return RawEvent.of(9094, RUN, StreamType.WEATHER, at, payload);
	}

	private static RawEvent lap(Instant runId, int driverNumber, int lapNumber, String dateStart, double duration) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("session_key", 9094);
		payload.put("driver_number", driverNumber);
		payload.put("lap_number", lapNumber);
		payload.put("date_start", dateStart);
		payload.put("lap_duration", duration);
		payload.put("is_pit_out_lap", false);
		return RawEvent.of(9094, runId, StreamType.LAPS, Instant.parse(dateStart), payload);
	}
}

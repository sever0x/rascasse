package io.github.sever0x.rascasse.processor.session;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.event.BestLap;
import io.github.sever0x.rascasse.event.BestSector;
import io.github.sever0x.rascasse.event.DriverSessionFacts;
import io.github.sever0x.rascasse.event.FeedKind;
import io.github.sever0x.rascasse.event.PartClock;
import io.github.sever0x.rascasse.event.Penalty;
import io.github.sever0x.rascasse.event.SessionPhase;
import io.github.sever0x.rascasse.event.SessionState;
import io.github.sever0x.rascasse.event.TrackFlag;
import io.github.sever0x.rascasse.processor.properties.ProcessorProperties;
import io.github.sever0x.rascasse.processor.session.SessionFixtures.Fold;
import io.github.sever0x.rascasse.processor.state.Payloads;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * The session fold against the Monaco 2023 archive: flags, the qualifying clock and knock-out zone,
 * best laps by part with deleted laps, weather, DRS and penalties.
 */
class SessionFactsTest {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();
	private static final QualifyingRegulations REGULATIONS = new ProcessorProperties().getQualifying().toRegulations();
	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");

	private static SessionState state(SessionFacts facts) {
		return facts.toState(1L, RUN, 1L, RUN);
	}

	private static SessionState stateAt(long sessionKey, String until) {
		return state(SessionFixtures.fold(sessionKey, false, Instant.parse(until), (timed, fold) -> { }).facts());
	}

	private static SessionState finalState(long sessionKey) {
		return state(SessionFixtures.fold(sessionKey, false).facts());
	}

	private static DriverSessionFacts driver(SessionState state, int driverNumber) {
		assertThat(state.drivers()).as("facts of driver %d", driverNumber).containsKey(driverNumber);
		return state.drivers().get(driverNumber);
	}

	@Test
	void trackFlagFollowsTheLatestFlagRecord() {
		assertThat(stateAt(9094, "2023-05-28T13:03:05Z").trackFlag()).isEqualTo(TrackFlag.GREEN);
		assertThat(stateAt(9094, "2023-05-28T14:51:59Z").trackFlag()).isEqualTo(TrackFlag.CHEQUERED);
		assertThat(finalState(9094).trackFlag()).isEqualTo(TrackFlag.CHEQUERED);

		assertThat(stateAt(9087, "2023-05-26T12:07:06Z").trackFlag()).isEqualTo(TrackFlag.RED);
		assertThat(stateAt(9087, "2023-05-26T12:09:21Z").trackFlag()).as("track clear under a red flag").isEqualTo(TrackFlag.RED);
		assertThat(stateAt(9087, "2023-05-26T12:10:01Z").trackFlag()).isEqualTo(TrackFlag.GREEN);
		assertThat(stateAt(9087, "2023-05-26T12:26:17Z").trackFlag()).isEqualTo(TrackFlag.RED);
		assertThat(finalState(9087).trackFlag()).isEqualTo(TrackFlag.RED);

		assertThat(stateAt(9090, "2023-05-27T14:06:32Z").trackFlag()).isEqualTo(TrackFlag.DOUBLE_YELLOW);
		assertThat(stateAt(9090, "2023-05-27T14:06:51Z").trackFlag()).isEqualTo(TrackFlag.RED);
		assertThat(stateAt(9090, "2023-05-27T14:17:01Z").trackFlag()).isEqualTo(TrackFlag.GREEN);

		assertThat(stateAt(9088, "2023-05-26T16:00:01Z").trackFlag()).isEqualTo(TrackFlag.CHEQUERED);
		assertThat(stateAt(9088, "2023-05-26T16:01:13Z").trackFlag()).isEqualTo(TrackFlag.VSC);
		assertThat(stateAt(9088, "2023-05-26T16:05:48Z").trackFlag()).isEqualTo(TrackFlag.VSC_ENDING);
		assertThat(stateAt(9088, "2023-05-26T16:06:00Z").trackFlag()).isEqualTo(TrackFlag.CHEQUERED);

		assertThat(stateAt(9089, "2023-05-27T11:21:13Z").trackFlag()).isEqualTo(TrackFlag.VSC);
		assertThat(stateAt(9089, "2023-05-27T11:23:18Z").trackFlag()).isEqualTo(TrackFlag.VSC_ENDING);
		assertThat(stateAt(9089, "2023-05-27T11:23:31Z").trackFlag()).isEqualTo(TrackFlag.GREEN);
		assertThat(stateAt(9089, "2023-05-27T11:24:38Z").trackFlag()).isEqualTo(TrackFlag.RED);
	}

	@Test
	void syntheticSafetyCarStaysUntilTheTrackIsClear() {
		SessionFacts facts = SessionFacts.initial();
		Instant at = Instant.parse("2023-05-28T13:30:00Z");
		facts = facts.onControl(control("{\"category\":\"SafetyCar\",\"message\":\"SAFETY CAR DEPLOYED\"}"), at, SessionFixtures.RULES_2023);
		assertThat(state(facts).trackFlag()).isEqualTo(TrackFlag.SC);
		facts = facts.onControl(control("{\"category\":\"SafetyCar\",\"message\":\"SAFETY CAR IN THIS LAP\"}"), at, SessionFixtures.RULES_2023);
		assertThat(state(facts).trackFlag()).isEqualTo(TrackFlag.SC);
		facts = facts.onControl(control("{\"category\":\"Flag\",\"flag\":\"CLEAR\",\"scope\":\"Track\",\"message\":\"TRACK CLEAR\"}"),
				at, SessionFixtures.RULES_2023);
		assertThat(state(facts).trackFlag()).isEqualTo(TrackFlag.GREEN);
	}

	@Test
	void yellowSectorsAccumulateFromSectorScope() {
		SessionState twoSectors = stateAt(9094, "2023-05-28T12:21:00Z");
		assertThat(twoSectors.yellowSectors()).containsExactly(9, 10);
		assertThat(twoSectors.trackFlag()).isEqualTo(TrackFlag.DOUBLE_YELLOW);

		SessionState singleYellow = stateAt(9094, "2023-05-28T12:23:00Z");
		assertThat(singleYellow.yellowSectors()).containsExactly(10);
		assertThat(singleYellow.trackFlag()).isEqualTo(TrackFlag.DOUBLE_YELLOW);

		assertThat(stateAt(9094, "2023-05-28T12:23:08Z").yellowSectors()).isEmpty();
		assertThat(finalState(9094).yellowSectors()).as("every race yellow goes out on a CLEAR").isEmpty();
		assertThat(finalState(9087).yellowSectors()).containsExactly(2);
	}

	@Test
	void raceControlRepeatedRecordByRecordFoldsToTheSameFacts() {
		for (long sessionKey : new long[]{9087, 9088, 9089, 9090, 9094}) {
			SessionFacts once = SessionFacts.initial();
			SessionFacts twice = SessionFacts.initial();
			for (JsonNode record : SessionFixtures.read(sessionKey, "race_control")) {
				Instant at = SessionFixtures.at(record.get("date").asString());
				ParsedControl control = RaceControlParser.parse(record);
				once = once.onControl(control, at, SessionFixtures.RULES_2023);
				twice = twice.onControl(control, at, SessionFixtures.RULES_2023).onControl(control, at, SessionFixtures.RULES_2023);
			}
			assertThat(twice).as("session %d", sessionKey).isEqualTo(once);
		}
	}

	@Test
	void qualifyingPartClockCountsDownAndStopsOnAbort() {
		SessionState start = stateAt(9090, "2023-05-27T14:00:01Z");
		assertThat(start.qualifyingPart()).isEqualTo(1);
		assertThat(start.partClock()).isEqualTo(new PartClock(1080, 1080, Instant.parse("2023-05-27T14:00:00.092Z")));

		PartClock stopped = stateAt(9090, "2023-05-27T14:06:50Z").partClock();
		assertThat(stopped.runningSince()).isNull();
		assertThat(stopped.remainingSeconds()).isCloseTo(671.067, within(0.001));
		assertThat((long) stopped.remainingSeconds()).as("11:11 left").isEqualTo(11 * 60 + 11);

		PartClock resumed = stateAt(9090, "2023-05-27T14:17:01Z").partClock();
		assertThat(resumed.runningSince()).isEqualTo(Instant.parse("2023-05-27T14:17:00.111Z"));
		Instant zero = resumed.runningSince().plusMillis(Math.round(resumed.remainingSeconds() * 1000));
		assertThat(Duration.between(zero, Instant.parse("2023-05-27T14:28:12Z")).abs()).isLessThanOrEqualTo(Duration.ofSeconds(1));

		assertThat(stateAt(9090, "2023-05-27T14:28:13Z").partClock()).isEqualTo(new PartClock(1080, 0, null));
		assertThat(stateAt(9090, "2023-05-27T14:36:01Z").partClock()).isEqualTo(new PartClock(900, 900, Instant.parse("2023-05-27T14:36:00.098Z")));
		assertThat(stateAt(9090, "2023-05-27T14:59:01Z").partClock()).isEqualTo(new PartClock(720, 720, Instant.parse("2023-05-27T14:59:00.098Z")));
	}

	@Test
	void qualifying2026PartClocks() {
		SessionFacts facts = SessionFacts.initial().onSession(2026, "Qualifying", REGULATIONS);

		facts = status(facts, 1, "STARTED", "2026-10-03T12:00:00Z");
		assertThat(state(facts).partClock().durationSeconds()).isEqualTo(1080);
		facts = status(facts, 1, "FINISHED", "2026-10-03T12:18:00Z");
		assertThat(state(facts).eliminatedFrom()).isEqualTo(17);
		facts = status(facts, 2, "STARTED", "2026-10-03T12:25:00Z");
		facts = status(facts, 2, "FINISHED", "2026-10-03T12:40:00Z");
		assertThat(state(facts).eliminatedFrom()).isEqualTo(11);
		facts = status(facts, 3, "STARTED", "2026-10-03T12:48:00Z");
		assertThat(state(facts).partClock().durationSeconds()).isEqualTo(780);
	}

	/** SQ1 as race control of session 11379 reports it, with a red flag. */
	@Test
	void sprintQualifying2026WithRedFlag() {
		SessionFacts facts = SessionFacts.initial().onSession(2026, "Sprint Qualifying", REGULATIONS);

		facts = status(facts, 1, "STARTED", "2026-07-03T12:30:02Z");
		assertThat(state(facts).partClock()).isEqualTo(new PartClock(720, 720, Instant.parse("2026-07-03T12:30:02Z")));
		facts = status(facts, 1, "ABORTED", "2026-07-03T12:35:51Z");
		assertThat(state(facts).partClock()).isEqualTo(new PartClock(720, 371, null));
		facts = status(facts, 1, "STARTED", "2026-07-03T12:46:00Z");
		assertThat(state(facts).partClock()).isEqualTo(new PartClock(720, 371, Instant.parse("2026-07-03T12:46:00Z")));
		facts = status(facts, 1, "FINISHED", "2026-07-03T12:52:09Z");
		assertThat(state(facts).partClock().remainingSeconds()).isCloseTo(2, within(0.001));
		facts = status(facts, 2, "STARTED", "2026-07-03T13:00:00Z");
		assertThat(state(facts).partClock().durationSeconds()).isEqualTo(600);
		facts = status(facts, 3, "STARTED", "2026-07-03T13:20:00Z");
		assertThat(state(facts).partClock().durationSeconds()).isEqualTo(480);
	}

	@Test
	void withoutSessionRecordUsesTheDefaultRegulation() {
		assertThat(SessionFacts.initial().rules(REGULATIONS)).isEqualTo(REGULATIONS.rulesFor(2026, "Qualifying"));
	}

	/** Nothing orders the two topics, so the facts must not depend on where the record lands. */
	@Test
	void theSessionRecordGivesTheSameFactsWhereverItArrives() {
		List<JsonNode> records = SessionFixtures.read(9090, "race_control");
		SessionFacts expected = foldWithSessionAt(records, 0);
		assertThat(expected.year()).isEqualTo(2023);
		for (int position = 1; position <= records.size(); position++) {
			assertThat(foldWithSessionAt(records, position)).as("sessions after %d records", position).isEqualTo(expected);
		}
	}

	@Test
	void lateSessionRecordRecomputesTheOpenPart() {
		SessionFacts late = status(SessionFacts.initial(), 1, "STARTED", "2023-05-27T14:00:00Z");
		late = status(late, 1, "ABORTED", "2023-05-27T14:05:00Z");
		late = status(late, 1, "STARTED", "2023-05-27T14:10:00Z");
		assertThat(late.partClock()).isEqualTo(new PartClock(1080, 780, Instant.parse("2023-05-27T14:10:00Z")));
		assertThat(late.knockoutFrom()).isEqualTo(17);

		SessionFacts known = late.onSession(2023, "Sprint Qualifying", REGULATIONS);

		assertThat(known.partClock()).isEqualTo(new PartClock(720, 420, Instant.parse("2023-05-27T14:10:00Z")));
		assertThat(known.knockoutFrom()).isEqualTo(16);
		assertThat(known.onSession(2023, "Sprint Qualifying", REGULATIONS)).as("a repeat").isEqualTo(known);
	}

	@Test
	void unknownSessionNameHasNoPartClock() {
		SessionFacts known = status(SessionFacts.initial().onSession(2026, "Shootout", REGULATIONS), 1, "STARTED", "2026-07-03T12:30:02Z");
		SessionFacts late = status(SessionFacts.initial(), 1, "STARTED", "2026-07-03T12:30:02Z").onSession(2026, "Shootout", REGULATIONS);

		assertThat(known.qualifyingPart()).isEqualTo(1);
		assertThat(known.partClock()).isNull();
		assertThat(known.knockoutFrom()).isNull();
		assertThat(late).isEqualTo(known);
	}

	@Test
	void readsAnOldStoreValueWithoutYear() {
		ObjectNode old = (ObjectNode) MAPPER.valueToTree(SessionFixtures.fold(9090, false).facts());
		old.remove("year");
		old.remove("sessionName");

		SessionFacts facts = MAPPER.treeToValue(old, SessionFacts.class);

		assertThat(facts.year()).isNull();
		assertThat(facts.sessionName()).isNull();
		assertThat(facts.qualifyingPart()).isEqualTo(3);
		assertThat(facts.rules(REGULATIONS)).isEqualTo(REGULATIONS.defaultRules());
	}

	/** One status record folded with the rules the facts themselves choose, as the processor does it. */
	private static SessionFacts status(SessionFacts facts, int part, String status, String at) {
		return facts.onControl(control("{\"category\":\"SessionStatus\",\"message\":\"SESSION " + status + "\",\"qualifying_phase\":"
				+ part + "}"), Instant.parse(at), facts.rules(REGULATIONS));
	}

	private static SessionFacts foldWithSessionAt(List<JsonNode> records, int position) {
		SessionFacts facts = SessionFacts.initial();
		for (int i = 0; i <= records.size(); i++) {
			if (i == position) {
				facts = facts.onSession(2023, "Qualifying", REGULATIONS);
			}
			if (i < records.size()) {
				facts = facts.onControl(RaceControlParser.parse(records.get(i)),
						SessionFixtures.at(records.get(i).get("date").asString()), facts.rules(REGULATIONS));
			}
		}
		return facts;
	}

	@Test
	void knockoutZoneIsFromPositionThresholds() {
		SessionState q1 = stateAt(9090, "2023-05-27T14:20:00Z");
		assertThat(q1.knockoutFrom()).isEqualTo(16);
		assertThat(q1.eliminatedFrom()).isNull();

		SessionState afterQ1 = stateAt(9090, "2023-05-27T14:30:00Z");
		assertThat(afterQ1.phase()).isEqualTo(SessionPhase.FINISHED);
		assertThat(afterQ1.eliminatedFrom()).isEqualTo(16);

		SessionState q2 = stateAt(9090, "2023-05-27T14:40:00Z");
		assertThat(q2.qualifyingPart()).isEqualTo(2);
		assertThat(q2.knockoutFrom()).isEqualTo(11);
		assertThat(q2.eliminatedFrom()).isEqualTo(16);

		assertThat(stateAt(9090, "2023-05-27T14:52:00Z").eliminatedFrom()).isEqualTo(11);

		SessionState q3 = stateAt(9090, "2023-05-27T15:05:00Z");
		assertThat(q3.qualifyingPart()).isEqualTo(3);
		assertThat(q3.knockoutFrom()).isNull();
		assertThat(q3.eliminatedFrom()).isEqualTo(11);

		SessionState race = finalState(9094);
		assertThat(race.qualifyingPart()).isNull();
		assertThat(race.partClock()).isNull();
		assertThat(race.knockoutFrom()).isNull();
		assertThat(race.eliminatedFrom()).isNull();
	}

	@Test
	void phaseFollowsTheSessionStatus() {
		assertThat(stateAt(9094, "2023-05-28T13:03:03Z").phase()).isEqualTo(SessionPhase.NOT_STARTED);
		assertThat(stateAt(9094, "2023-05-28T13:03:04Z").phase()).isEqualTo(SessionPhase.STARTED);
		assertThat(finalState(9094).phase()).isEqualTo(SessionPhase.FINISHED);
		assertThat(stateAt(9087, "2023-05-26T12:08:00Z").phase()).isEqualTo(SessionPhase.ABORTED);
	}

	@Test
	void bestByPartExcludesOutLapsAndDeletedLaps() {
		SessionState state = finalState(9090);
		int matched = 0;
		for (JsonNode result : SessionFixtures.read(9090, "session_result")) {
			int driver = Payloads.intField(result, "driver_number");
			Map<Integer, BestLap> byPart = driver(state, driver).bestByPart();
			for (int part = 1; part <= 3; part++) {
				JsonNode duration = result.get("duration").get(part - 1);
				BestLap best = byPart.get(part);
				if (duration.isNull()) {
					assertThat(best).as("driver %d Q%d", driver, part).isNull();
				} else {
					assertThat(best).as("driver %d Q%d", driver, part).isNotNull();
					assertThat(best.time()).as("driver %d Q%d", driver, part)
							.isEqualTo(TimeText.lap(Math.round(duration.doubleValue() * 1000)));
				}
				matched++;
			}
		}
		assertThat(matched).isEqualTo(60);
	}

	@Test
	void bestByPartCountsALapSetBeforeARedFlagStoppage() {
		// Lap 2, not lap 1: lap 1 is the out-lap. It starts at 14:03:14.465, before the red flag at
		// 14:06:49, in the first of the two windows of Q1.
		assertThat(driver(finalState(9090), 11).bestByPart()).containsExactly(Map.entry(1, new BestLap(11, 2, "1:13.850")));
	}

	@Test
	void gapToFastestIsNullForTheFastestDriverOfThePart() {
		SessionState practice = finalState(9087);
		assertThat(practice.sessionBest()).isEqualTo(new BestLap(55, 24, "1:13.372"));
		assertThat(driver(practice, 55).best()).isEqualTo(new BestLap(55, 24, "1:13.372"));
		assertThat(driver(practice, 55).gapToFastest()).isNull();
		assertThat(driver(practice, 14).gapToFastest()).isEqualTo("+0.338");
		assertThat(driver(practice, 44).gapToFastest()).isEqualTo("+0.663");
		assertThat(driver(practice, 55).bestByPart()).isEmpty();

		SessionState qualifying = finalState(9090);
		assertThat(qualifying.sessionBest()).isEqualTo(new BestLap(1, 29, "1:11.365"));
		assertThat(driver(qualifying, 1).gapToFastest()).isNull();
		assertThat(driver(qualifying, 14).gapToFastest()).isEqualTo("+0.084");
		assertThat(driver(qualifying, 11).best()).as("out in Q1, keeps the Q1 time").isEqualTo(new BestLap(11, 2, "1:13.850"));
		assertThat(driver(qualifying, 11).gapToFastest()).as("no lap in Q3").isNull();

		assertThat(finalState(9094).drivers().values()).extracting(DriverSessionFacts::gapToFastest).containsOnlyNulls();
	}

	@Test
	void deletedLapMatchedByDriverAndTimeNotNumber() {
		Map<Integer, LapHistory> histories = SessionFixtures.fold(9090, false).histories();
		List<String> deleted = new ArrayList<>();
		histories.forEach((driver, history) -> history.laps().stream().filter(LapEntry::deleted)
				.forEach(lap -> deleted.add(driver + "/" + lap.lapNumber() + "/" + lap.millis())));
		assertThat(deleted).containsExactlyInAnyOrder("55/1/112924", "11/3/115938", "63/10/85302", "16/10/109645",
				"44/11/90960", "22/14/97202", "10/20/93208");
		assertThat(histories.get(55).laps()).filteredOn(lap -> lap.lapNumber() == 2).singleElement()
				.satisfies(lap -> assertThat(lap.deleted()).as("the text says LAP 2, lap 2 is 75.006").isFalse());
		assertThat(histories.values()).allSatisfy(history -> assertThat(history.pendingDeletions()).isEmpty());
	}

	@Test
	void noQualifyingDeletionChangesTheDriversBest() {
		Map<Integer, BestLap> before = new HashMap<>();
		List<Integer> checked = new ArrayList<>();
		SessionFacts[] last = {SessionFacts.initial()};
		SessionFixtures.fold(9090, false, Instant.MAX, (timed, fold) -> {
			if (timed.type() == StreamType.RACE_CONTROL) {
				ParsedControl control = RaceControlParser.parse(timed.payload());
				if (control.kind() == FeedKind.LAP_DELETED) {
					int driver = control.driver();
					DriverSessionFacts was = state(last[0]).drivers().get(driver);
					DriverSessionFacts is = state(fold.facts()).drivers().get(driver);
					before.put(driver, was == null ? null : was.best());
					assertThat(is == null ? null : is.best()).as("driver %d", driver).isEqualTo(before.get(driver));
					checked.add(driver);
				}
			}
			last[0] = fold.facts();
		});
		assertThat(checked).containsExactly(55, 11, 63, 16, 44, 22, 10);
	}

	@Test
	void deletionArrivingBeforeTheLapOpensWaitsInHistory() {
		SessionFacts facts = SessionFacts.initial();
		LapHistory history = LapHistory.empty().onDeletion(77_221);
		assertThat(history.pendingDeletions()).containsExactly(77_221L);
		assertThat(history.onDeletion(77_221)).as("a repeat").isEqualTo(history);

		history = history.onLap(lap(27, 3, "2023-05-28T13:06:24.813Z", 77.221, false), facts);
		assertThat(history.laps()).isEmpty();
		history = history.onLap(lap(27, 4, "2023-05-28T13:07:42.062Z", 77.148, false), facts);

		assertThat(history.pendingDeletions()).isEmpty();
		assertThat(history.laps()).singleElement().satisfies(lap -> {
			assertThat(lap.lapNumber()).isEqualTo(3);
			assertThat(lap.deleted()).isTrue();
		});
		assertThat(history.bests()).isEmpty();
		assertThat(history.onDeletion(77_221)).as("a repeat after the match").isEqualTo(history);
	}

	@Test
	void lapOpensOnlyWhenTheNextLapArrives() {
		SessionFacts facts = SessionFacts.initial();
		LapHistory history = LapHistory.empty()
				.onLap(lap(44, 33, "2023-05-28T13:45:17.725Z", 75.65, false), facts);
		assertThat(history.bests()).isEmpty();
		assertThat(history.onLap(lap(44, 33, "2023-05-28T13:45:17.725Z", 75.65, false), facts)).as("a repeat").isEqualTo(history);

		history = history.onLap(lap(44, 34, "2023-05-28T13:46:32.927Z", 78.357, false), facts);
		assertThat(history.bests()).containsKey(0);
		assertThat(history.bests().get(0).lap()).isEqualTo(new LapMark(33, 75_650, Instant.parse("2023-05-28T13:45:17.725Z")));

		LapHistory skipped = LapHistory.empty()
				.onLap(lap(44, 33, "2023-05-28T13:45:17.725Z", 75.65, false), facts)
				.onLap(lap(44, 35, "2023-05-28T13:47:51.000Z", 78.0, false), facts);
		assertThat(skipped.laps()).as("lap 33 is not the one before 35").isEmpty();
	}

	@Test
	void oneDeletionAffectsTheDriversBestLap() {
		assertThat(driver(stateAt(9094, "2023-05-28T13:07:43Z"), 27).best()).isEqualTo(new BestLap(27, 3, "1:17.221"));
		assertThat(driver(stateAt(9094, "2023-05-28T13:07:57Z"), 27).best()).isEqualTo(new BestLap(27, 1, "2:00.530"));
		assertThat(driver(stateAt(9094, "2023-05-28T13:08:59.201Z"), 27).best()).isEqualTo(new BestLap(27, 4, "1:17.148"));

		Map<Integer, LapHistory> histories = SessionFixtures.fold(9094, false).histories();
		assertThat(histories.values().stream().mapToLong(history -> history.laps().stream().filter(LapEntry::deleted).count()).sum())
				.as("every timed race deletion found its lap").isEqualTo(27);
		assertThat(histories.values()).allSatisfy(history -> assertThat(history.pendingDeletions()).isEmpty());
	}

	@Test
	void sessionBestIsTheMinimumAcrossAllDrivers() {
		SessionState race = finalState(9094);
		assertThat(race.sessionBest()).isEqualTo(new BestLap(44, 33, "1:15.650"));
		assertThat(race.sessionBestSectors()).containsExactly(
				new BestSector(1, 16, "19.730"), new BestSector(2, 10, "35.628"), new BestSector(3, 16, "20.059"));
		assertThat(driver(race, 44).best()).isEqualTo(new BestLap(44, 33, "1:15.650"));
		assertThat(driver(race, 44).bestSectors()).hasSize(3);

		assertThat(stateAt(9094, "2023-05-28T13:03:03Z").sessionBest()).isNull();
		assertThat(stateAt(9094, "2023-05-28T13:03:03Z").sessionBestSectors()).isEmpty();
	}

	@Test
	void weatherFollowsTheLatestRecordAndRainfall() {
		List<String> rainfall = new ArrayList<>();
		Boolean[] raining = {null};
		SessionFixtures.fold(9094, true, Instant.MAX, (timed, fold) -> {
			if (timed.type() == StreamType.WEATHER) {
				assertThat(fold.facts().weather()).isNotNull();
				boolean now = fold.facts().weather().rainfall();
				if (raining[0] == null || raining[0] != now) {
					rainfall.add(timed.at() + "=" + now);
					raining[0] = now;
				}
			}
		});
		assertThat(rainfall).containsExactly("2023-05-28T12:01:43.398Z=false", "2023-05-28T14:12:43.946Z=true", "2023-05-28T14:38:43.949Z=false");

		SessionState first = state(SessionFixtures.fold(9094, true, Instant.parse("2023-05-28T12:01:44Z"), (timed, fold) -> { }).facts());
		assertThat(first.weather()).isEqualTo(new io.github.sever0x.rascasse.event.Weather(25.8, 47.4, 39, 1013.7, 1.0, 149, false));

		SessionFixtures.fold(9090, true, Instant.MAX, (timed, fold) -> {
			if (fold.facts().weather() != null) {
				assertThat(fold.facts().weather().rainfall()).isFalse();
			}
		});
	}

	@Test
	void drsFollowsTheDrsCategory() {
		assertThat(stateAt(9094, "2023-05-28T12:57:00Z").drsEnabled()).isNull();
		assertThat(stateAt(9094, "2023-05-28T12:57:08Z").drsEnabled()).isFalse();
		assertThat(stateAt(9094, "2023-05-28T13:05:56Z").drsEnabled()).isTrue();
	}

	@Test
	void penaltiesInvestigationsAndBlackAndWhiteStayForTheSession() {
		SessionState race = finalState(9094);
		assertThat(driver(race, 27).penalties()).extracting(Penalty::seconds, Penalty::at).containsExactly(
				org.assertj.core.groups.Tuple.tuple(5, Instant.parse("2023-05-28T13:08:42Z")),
				org.assertj.core.groups.Tuple.tuple(10, Instant.parse("2023-05-28T14:29:26Z")));
		assertThat(driver(race, 27).penalties().getFirst().reason()).isEqualTo("FIA STEWARDS: 5 SECOND TIME PENALTY FOR CAR 27 (HUL) - CAUSING A COLLISION");
		assertThat(driver(race, 2).penalties()).extracting(Penalty::seconds).containsExactly(5);
		assertThat(driver(race, 63).penalties()).extracting(Penalty::seconds).containsExactly(5);
		assertThat(race.drivers().values().stream().mapToInt(facts -> facts.penalties().size()).sum()).isEqualTo(4);

		for (int driver : new int[]{55, 18, 23, 20, 14, 11, 10}) {
			assertThat(driver(race, driver).blackAndWhite()).as("driver %d", driver).isTrue();
		}
		assertThat(driver(race, 1).blackAndWhite()).isFalse();

		SessionState underInvestigation = stateAt(9094, "2023-05-28T13:08:08Z");
		assertThat(driver(underInvestigation, 27).underInvestigation()).isTrue();
		assertThat(driver(underInvestigation, 63).underInvestigation()).isTrue();
		SessionState cleared = stateAt(9094, "2023-05-28T13:11:32Z");
		assertThat(driver(cleared, 63).underInvestigation()).as("no further investigation").isFalse();
		assertThat(driver(cleared, 27).underInvestigation()).as("the penalty decided it").isFalse();
	}

	@Test
	void factsAndHistoryRoundTripThroughJson() {
		Fold fold = SessionFixtures.fold(9090, true);
		SessionFacts facts = MAPPER.readValue(MAPPER.writeValueAsString(fold.facts()), SessionFacts.class);
		assertThat(facts).isEqualTo(fold.facts());
		LapHistory history = fold.histories().get(11);
		assertThat(MAPPER.readValue(MAPPER.writeValueAsString(history), LapHistory.class)).isEqualTo(history);
	}

	private static ParsedControl control(String json) {
		return RaceControlParser.parse(MAPPER.readTree(json));
	}

	private static JsonNode lap(int driver, int lapNumber, String dateStart, double duration, boolean pitOut) {
		return MAPPER.readTree("{\"driver_number\":" + driver + ",\"lap_number\":" + lapNumber + ",\"date_start\":\"" + dateStart
				+ "\",\"lap_duration\":" + duration + ",\"is_pit_out_lap\":" + pitOut
				+ ",\"duration_sector_1\":20.0,\"duration_sector_2\":35.0,\"duration_sector_3\":20.65}");
	}
}

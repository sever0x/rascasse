package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.processor.session.ParsedControl.Action;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.tuple;

/**
 * The parser against the race control records of all five Monaco 2023 sessions, and against text the
 * archive does not hold.
 */
class RaceControlParserTest {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();
	private static final long[] SESSIONS = {9087, 9088, 9089, 9090, 9094};

	private static List<ParsedControl> parsed(long sessionKey) {
		return SessionFixtures.read(sessionKey, "race_control").stream().map(RaceControlParser::parse).toList();
	}

	private static List<ParsedControl> parsed(long sessionKey, FeedKind kind) {
		return parsed(sessionKey).stream().filter(control -> control.kind() == kind).toList();
	}

	private static ParsedControl parse(String json) {
		return RaceControlParser.parse(MAPPER.readTree(json));
	}

	private static ParsedControl other(String message) {
		return parse("{\"category\":\"Other\",\"message\":\"" + message + "\"}");
	}

	@Test
	void blueFlagGivesTheDriverFromTheField() {
		List<ParsedControl> blue = parsed(9094, FeedKind.BLUE_FLAG);

		assertThat(blue).hasSize(110).allSatisfy(control -> assertThat(control.driverNumbers()).hasSize(1));
		Map<Integer, Long> perDriver = blue.stream().collect(Collectors.groupingBy(ParsedControl::driver, TreeMap::new, Collectors.counting()));
		assertThat(perDriver).containsEntry(20, 24L).containsEntry(2, 17L).containsEntry(27, 13L);
		assertThat(blue.getFirst().flag()).isEqualTo("BLUE");
		assertThat(blue.getFirst().driver()).isEqualTo(23);
	}

	@Test
	void blackAndWhiteIsParsed() {
		assertThat(parsed(9094, FeedKind.BLACK_AND_WHITE)).extracting(ParsedControl::driver)
				.containsExactly(55, 18, 23, 20, 14, 11, 10);
	}

	@Test
	void flagWithSectorScopeGivesYellowDoubleYellowClear() {
		List<ParsedControl> sectorFlags = parsed(9094, FeedKind.FLAG).stream().filter(control -> control.sector() != null).toList();

		Map<String, Long> perFlag = sectorFlags.stream().collect(Collectors.groupingBy(ParsedControl::flag, Collectors.counting()));
		assertThat(perFlag).containsExactlyInAnyOrderEntriesOf(Map.of("YELLOW", 16L, "DOUBLE YELLOW", 10L, "CLEAR", 26L));
		assertThat(sectorFlags.getFirst()).extracting(ParsedControl::flag, ParsedControl::sector).containsExactly("DOUBLE YELLOW", 9);
	}

	@Test
	void flagWithTrackScopeGivesGreenRedChequered() {
		assertThat(trackFlags(9087, "RED")).isEqualTo(2);
		assertThat(trackFlags(9088, "RED")).isEqualTo(1);
		assertThat(trackFlags(9089, "RED")).isEqualTo(1);
		assertThat(trackFlags(9090, "RED")).isEqualTo(1);
		assertThat(trackFlags(9094, "CHEQUERED")).isEqualTo(1);
		assertThat(trackFlags(9090, "CHEQUERED")).isEqualTo(6);
		assertThat(trackFlags(9094, "GREEN")).isEqualTo(2);
		assertThat(trackFlags(9087, "CLEAR")).isEqualTo(2);
	}

	private static long trackFlags(long sessionKey, String flag) {
		return parsed(sessionKey, FeedKind.FLAG).stream()
				.filter(control -> control.sector() == null && flag.equals(control.flag()))
				.count();
	}

	@Test
	void sessionStatusGivesStartedAbortedFinishedWithPart() {
		assertThat(parsed(9090, FeedKind.SESSION)).extracting(ParsedControl::action, ParsedControl::qualifyingPart).containsExactly(
				tuple(Action.STARTED, 1), tuple(Action.ABORTED, 1), tuple(Action.STARTED, 1), tuple(Action.FINISHED, 1),
				tuple(Action.STARTED, 2), tuple(Action.FINISHED, 2),
				tuple(Action.STARTED, 3), tuple(Action.FINISHED, 3));
		assertThat(parsed(9094, FeedKind.SESSION)).extracting(ParsedControl::action, ParsedControl::qualifyingPart)
				.containsExactly(tuple(Action.STARTED, null), tuple(Action.FINISHED, null));
	}

	@Test
	void safetyCarGivesDeployedEndingAndDistinguishesVirtual() {
		assertThat(parsed(9088, FeedKind.SAFETY_CAR)).extracting(ParsedControl::flag, ParsedControl::action)
				.containsExactly(tuple("VSC", Action.DEPLOYED), tuple("VSC", Action.ENDING));
		assertThat(parsed(9089, FeedKind.SAFETY_CAR)).extracting(ParsedControl::flag, ParsedControl::action)
				.containsExactly(tuple("VSC", Action.DEPLOYED), tuple("VSC", Action.ENDING));

		assertThat(parse("{\"category\":\"SafetyCar\",\"message\":\"SAFETY CAR DEPLOYED\"}"))
				.extracting(ParsedControl::kind, ParsedControl::flag, ParsedControl::action)
				.containsExactly(FeedKind.SAFETY_CAR, "SC", Action.DEPLOYED);
		assertThat(parse("{\"category\":\"SafetyCar\",\"message\":\"SAFETY CAR IN THIS LAP\"}").action()).isEqualTo(Action.IN_THIS_LAP);
	}

	@Test
	void drsGivesEnabledAndDisabled() {
		assertThat(parsed(9094, FeedKind.DRS)).extracting(ParsedControl::action).containsExactly(Action.DISABLED, Action.ENABLED);
	}

	@Test
	void penaltyRegexExtractsSecondsAndDriver() {
		assertThat(parsed(9094, FeedKind.PENALTY)).extracting(ParsedControl::driver, ParsedControl::penaltySeconds)
				.containsExactly(tuple(27, 5), tuple(2, 5), tuple(63, 5), tuple(27, 10));

		List<ParsedControl> penaltyWord = parsed(9094).stream().filter(control -> control.message().contains("PENALTY")).toList();
		assertThat(penaltyWord).hasSize(6);
		assertThat(penaltyWord).filteredOn(control -> control.kind() == FeedKind.INVESTIGATION)
				.extracting(ParsedControl::driver).containsExactly(27, 27);

		assertThat(other("FIA STEWARDS: DRIVE THROUGH PENALTY FOR CAR 16 (LEC) - PIT LANE INFRINGEMENT"))
				.extracting(ParsedControl::kind, ParsedControl::penaltySeconds, ParsedControl::driver)
				.containsExactly(FeedKind.PENALTY, 0, 16);
		assertThat(other("FIA STEWARDS: 10 SECOND STOP AND GO PENALTY FOR CAR 4 (NOR) - UNSAFE RELEASE"))
				.extracting(ParsedControl::kind, ParsedControl::penaltySeconds, ParsedControl::driver)
				.containsExactly(FeedKind.PENALTY, 0, 4);
	}

	@Test
	void investigationAndNoFurtherActionToggleTheFlag() {
		assertThat(other("FIA STEWARDS: TURN 5 INCIDENT INVOLVING CARS 27 (HUL) AND 2 (SAR) UNDER INVESTIGATION - CAUSING A COLLISION"))
				.extracting(ParsedControl::kind, ParsedControl::action, ParsedControl::driverNumbers)
				.containsExactly(FeedKind.INVESTIGATION, Action.OPENED, List.of(27, 2));
		assertThat(other("INCIDENT INVOLVING CAR 63 (RUS) NOTED - INCORRECT STARTING LOCATION"))
				.extracting(ParsedControl::kind, ParsedControl::action, ParsedControl::driverNumbers)
				.containsExactly(FeedKind.INVESTIGATION, Action.OPENED, List.of(63));
		assertThat(other("FIA STEWARDS: INCIDENT INVOLVING CAR 63 (RUS) REVIEWED NO FURTHER INVESTIGATION - INCORRECT STARTING LOCATION"))
				.extracting(ParsedControl::kind, ParsedControl::action, ParsedControl::driverNumbers)
				.containsExactly(FeedKind.INVESTIGATION, Action.CLOSED, List.of(63));
		assertThat(other("FIA STEWARDS: INCIDENT INVOLVING CAR 22 (TSU) WILL BE INVESTIGATED AFTER THE SESSION - SPEEDING IN THE PIT LANE"))
				.extracting(ParsedControl::kind, ParsedControl::action)
				.containsExactly(FeedKind.INVESTIGATION, Action.OPENED);
	}

	@Test
	void lapDeletedWithTimeIsParsed() {
		ParsedControl hulkenberg = other("CAR 27 (HUL) TIME 1:17.221 DELETED - TRACK LIMITS AT TURN 10 LAP 3 15:07:13");
		assertThat(hulkenberg).extracting(ParsedControl::kind, ParsedControl::driver, ParsedControl::deletedLapMillis)
				.containsExactly(FeedKind.LAP_DELETED, 27, 77_221L);

		List<ParsedControl> qualifying = parsed(9090, FeedKind.LAP_DELETED);
		assertThat(qualifying).extracting(ParsedControl::driver, ParsedControl::deletedLapMillis).containsExactly(
				tuple(55, 112_924L), tuple(11, 115_938L), tuple(63, 85_302L), tuple(16, 109_645L),
				tuple(44, 90_960L), tuple(22, 97_202L), tuple(10, 93_208L));
		List<ParsedControl> race = parsed(9094, FeedKind.LAP_DELETED);
		assertThat(race).hasSize(31);
		assertThat(race).filteredOn(control -> control.deletedLapMillis() != null).hasSize(27);
	}

	@Test
	void lapDeletedWithoutTimeHasNoTime() {
		ParsedControl albon = other("CAR 23 (ALB) LAP DELETED - TRACK LIMITS AT TURN 11 LAP 52 16:12:10 (PIT)");
		assertThat(albon).extracting(ParsedControl::kind, ParsedControl::driver, ParsedControl::deletedLapMillis)
				.containsExactly(FeedKind.LAP_DELETED, 23, null);

		assertThat(parsed(9094, FeedKind.LAP_DELETED)).filteredOn(control -> control.deletedLapMillis() == null)
				.extracting(ParsedControl::driver).containsExactly(23, 63, 44, 10);
	}

	@Test
	void carsAndPatternGivesTwoDrivers() {
		assertThat(other("TURN 9 INCIDENT INVOLVING CARS 4 (NOR) AND 16 (LEC) NOTED - IMPEDING").driverNumbers()).containsExactly(4, 16);
		assertThat(other("FIRST CAR TO TAKE THE FLAG - CAR 1 (VER)"))
				.extracting(ParsedControl::kind, ParsedControl::driverNumbers)
				.containsExactly(FeedKind.OTHER, List.of(1));
	}

	@Test
	void unknownTextGivesOther() {
		assertThat(other("PINK HEAD PADDING MATERIAL MUST BE USED"))
				.extracting(ParsedControl::kind, ParsedControl::driverNumbers)
				.containsExactly(FeedKind.OTHER, List.of());
		assertThat(parse("{}").kind()).isEqualTo(FeedKind.OTHER);
		assertThat(parse("{\"category\":\"Flag\",\"flag\":null,\"scope\":\"Sector\",\"sector\":\"x\",\"message\":7}").kind())
				.isEqualTo(FeedKind.FLAG);
		assertThat(parse("{\"category\":\"SessionStatus\",\"qualifying_phase\":\"Q\",\"message\":\"SESSION SUSPENDED\"}"))
				.extracting(ParsedControl::kind, ParsedControl::action, ParsedControl::qualifyingPart)
				.containsExactly(FeedKind.SESSION, null, null);
		assertThat(other("CAR 99999999999 (XXX) TIME 99:99.999 DELETED").kind()).isEqualTo(FeedKind.LAP_DELETED);
		assertThat(parse("[1,2]").kind()).isEqualTo(FeedKind.OTHER);
	}

	@Test
	void aMissingRecordGivesOtherWithAnEmptyMessage() {
		// A record whose payload is JSON null reaches the parser as null; the node must not throw.
		assertThatCode(() -> RaceControlParser.parse(null)).doesNotThrowAnyException();
		assertThat(RaceControlParser.parse(null))
				.extracting(ParsedControl::kind, ParsedControl::message, ParsedControl::driverNumbers)
				.containsExactly(FeedKind.OTHER, "", List.of());
	}

	@Test
	void allThreeHundredEightyRecordsOfAllFiveSessionsParseWithoutException() {
		List<JsonNode> records = new ArrayList<>();
		for (long sessionKey : SESSIONS) {
			records.addAll(SessionFixtures.read(sessionKey, "race_control"));
		}
		assertThat(records).hasSize(380);

		List<ParsedControl> results = new ArrayList<>();
		assertThatCode(() -> records.forEach(record -> results.add(RaceControlParser.parse(record)))).doesNotThrowAnyException();

		// OTHER is left for text no pattern covers: none of the words a pattern looks for.
		assertThat(results).filteredOn(control -> control.kind() == FeedKind.OTHER)
				.extracting(ParsedControl::message)
				.noneMatch(message -> message.contains("PENALTY FOR CAR") || message.contains("DELETED")
						|| message.contains("INVESTIGAT") || message.contains("NOTED"));
		assertThat(results).filteredOn(control -> control.kind() == FeedKind.OTHER).isNotEmpty();
	}
}

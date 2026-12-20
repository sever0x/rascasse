package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.topology.FeedMapper;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The feed of the 2023 Monaco race: every race control record, overtake, team radio clip and pit stop
 * becomes one event on {@code session.feed}, keyed by the session.
 */
class FeedMapperTest {

	private static final long RACE = 9094;
	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");
	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");
	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	private ProcessorDriver driver;

	@BeforeEach
	void setUp() {
		driver = new ProcessorDriver();
	}

	@AfterEach
	void tearDown() {
		driver.close();
	}

	private List<TestRecord<String, FeedEvent>> playRace() {
		driver.pipeAll(FixtureRace.events(RACE, RUN, SESSION_START, EnumSet.of(StreamType.DRIVERS, StreamType.POSITION,
				StreamType.LAPS, StreamType.STINTS, StreamType.RACE_CONTROL, StreamType.WEATHER, StreamType.OVERTAKES,
				StreamType.TEAM_RADIO)));
		return driver.feed();
	}

	@Test
	void everyRaceControlRecordBecomesOneFeedEvent() {
		List<TestRecord<String, FeedEvent>> feed = playRace();

		Map<FeedKind, Long> byKind = feed.stream().collect(Collectors.groupingBy(record -> record.value().kind(), Collectors.counting()));
		long raceControl = feed.size() - byKind.getOrDefault(FeedKind.OVERTAKE, 0L) - byKind.getOrDefault(FeedKind.TEAM_RADIO, 0L)
				- byKind.getOrDefault(FeedKind.PIT_STOP, 0L);
		assertThat(raceControl).isEqualTo(244);
		assertThat(byKind).containsEntry(FeedKind.OVERTAKE, 146L).containsEntry(FeedKind.TEAM_RADIO, 195L)
				.containsEntry(FeedKind.PIT_STOP, 37L).containsEntry(FeedKind.BLUE_FLAG, 110L);
		assertThat(feed).hasSize(622);
		assertThat(feed).extracting(TestRecord::key).containsOnly("9094");
		assertThat(feed).extracting(record -> record.value().id()).doesNotHaveDuplicates();
		assertThat(feed).extracting(record -> record.value().runId()).containsOnly(RUN);
	}

	@Test
	void raceControlEventCarriesTheParsedFields() {
		// 13:08:42: the first time penalty of the race, to driver 27, named only in the text.
		RawEvent penalty = FixtureRace.events(RACE, RUN, SESSION_START, EnumSet.of(StreamType.RACE_CONTROL)).stream()
				.filter(event -> event.payload().get("message").asString().startsWith("FIA STEWARDS: 5 SECOND TIME PENALTY FOR CAR 27"))
				.findFirst()
				.orElseThrow();

		FeedEvent event = FeedMapper.map(penalty);

		assertThat(event).isNotNull();
		assertThat(event.kind()).isEqualTo(FeedKind.PENALTY);
		assertThat(event.driverNumbers()).containsExactly(27);
		assertThat(event.eventTime()).isEqualTo(Instant.parse("2023-05-28T13:08:42Z"));
		assertThat(event.message()).isEqualTo(penalty.payload().get("message").asString());
		assertThat(event.lapNumber()).isNotNull();
		assertThat(event.sessionKey()).isEqualTo(RACE);
	}

	@Test
	void overtakeEventCarriesBothDriverNumbers() {
		Optional<FeedEvent> first = playRace().stream().map(TestRecord::value)
				.filter(event -> event.kind() == FeedKind.OVERTAKE)
				.findFirst();
		assertThat(first).isPresent();
		FeedEvent overtake = first.get();

		// The first overtake of the race: 21 past 81 for 11th at 13:03:19.895.
		assertThat(overtake.driverNumbers()).containsExactly(21, 81);
		assertThat(overtake.position()).isEqualTo(11);
		assertThat(overtake.eventTime()).isEqualTo(Instant.parse("2023-05-28T13:03:19.895Z"));
		assertThat(overtake.message()).isNull();
	}

	@Test
	void teamRadioEventCarriesTheRecordingUrl() {
		Optional<FeedEvent> first = playRace().stream().map(TestRecord::value)
				.filter(event -> event.kind() == FeedKind.TEAM_RADIO)
				.findFirst();
		assertThat(first).isPresent();
		FeedEvent radio = first.get();

		assertThat(radio.driverNumbers()).containsExactly(18);
		assertThat(radio.recordingUrl()).isEqualTo("https://livetiming.formula1.com/static/2023/2023-05-28_Monaco_Grand_Prix/"
				+ "2023-05-28_Race/TeamRadio/LANSTR01_18_20230528_131050.mp3");
		assertThat(radio.eventTime()).isEqualTo(Instant.parse("2023-05-28T12:11:31.535Z"));
	}

	@Test
	void onlyStintsAfterTheFirstBecomePitStopEvents() {
		List<FeedEvent> pitStops = playRace().stream().map(TestRecord::value)
				.filter(event -> event.kind() == FeedKind.PIT_STOP)
				.toList();

		assertThat(pitStops).hasSize(37);
		// Driver 1 pits once, onto intermediates, at the end of lap 55: the stop is on the in-lap.
		FeedEvent driverOne = pitStops.stream().filter(event -> event.driverNumbers().equals(List.of(1))).findFirst().orElseThrow();
		assertThat(driverOne.lapNumber()).isEqualTo(55);
		assertThat(driverOne.compound()).isEqualTo("INTERMEDIATE");
		assertThat(driverOne.tyreAgeAtStart()).isEqualTo(0);
		assertThat(driverOne.eventTime()).isEqualTo(Instant.parse("2023-05-28T14:15:42.427Z"));
		// Driver 11 pits five times, more than anyone else.
		assertThat(pitStops).filteredOn(event -> event.driverNumbers().equals(List.of(11))).hasSize(5);
	}

	@Test
	void aPitStopIsOnTheLapBeforeTheFirstLapOfTheStint() {
		// Abu Dhabi 2026, driver 16: pits on lap 21, and lap_start 22 is already the out-lap.
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", 16).put("stint_number", 2).put("lap_start", 22).put("compound", "HARD");

		FeedEvent pitStop = FeedMapper.map(RawEvent.ofStint(RACE, RUN, SESSION_START, payload, 22, true));

		assertThat(pitStop.lapNumber()).isEqualTo(21);
	}

	@Test
	void aStintWithNoPitStopGivesNoFeedEvent() {
		// Spa 2025, driver 1: OpenF1 splits the first stint at the suspended start, and no car stops.
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", 1).put("stint_number", 2).put("lap_start", 2).put("compound", "MEDIUM");

		assertThat(FeedMapper.map(RawEvent.ofStint(RACE, RUN, SESSION_START, payload, 2, false))).isNull();
	}

	@Test
	void aStintThatDoesNotSayWhetherTheCarStoppedIsAPitStop() {
		// A record written before stintPitStop existed, or one replay found no laps for.
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", 16).put("stint_number", 2).put("lap_start", 22).put("compound", "HARD");

		FeedEvent pitStop = FeedMapper.map(RawEvent.ofStint(RACE, RUN, SESSION_START, payload, 22, null));

		assertThat(pitStop.kind()).isEqualTo(FeedKind.PIT_STOP);
		assertThat(pitStop.lapNumber()).isEqualTo(21);
	}

	@Test
	void idIsStableAcrossARepeatOfTheSameRecord() {
		RawEvent record = FixtureRace.events(RACE, RUN, SESSION_START, EnumSet.of(StreamType.TEAM_RADIO)).getFirst();

		driver.pipe(record);
		driver.pipe(record);
		List<TestRecord<String, FeedEvent>> feed = driver.feed();

		assertThat(feed).hasSize(2);
		assertThat(feed.get(1).value()).isEqualTo(feed.get(0).value());
		byte[] first = ProcessorSerdes.feedEvent().serializer().serialize("session.feed", feed.get(0).value());
		byte[] second = ProcessorSerdes.feedEvent().serializer().serialize("session.feed", feed.get(1).value());
		assertThat(new String(second, StandardCharsets.UTF_8)).isEqualTo(new String(first, StandardCharsets.UTF_8));
		assertThat(feed.getFirst().value().id()).isEqualTo(FeedEvent.idOf("team_radio", record.eventTime(),
				MAPPER.writeValueAsString(record.payload())));
	}

	@Test
	void aRecordThisBuildCannotReadIsDroppedNotThrown() {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", "not a number");
		payload.put("stint_number", "two");
		RawEvent stint = new RawEvent(RACE, RUN, null, "stints", SESSION_START, payload, null, null);
		RawEvent noTime = new RawEvent(RACE, RUN, null, "overtakes", null, MAPPER.createObjectNode(), null, null);

		assertThat(FeedMapper.map(stint)).isNull();
		assertThat(FeedMapper.map(noTime)).isNull();
		assertThat(FeedMapper.map(new RawEvent(RACE, RUN, null, "race_control", SESSION_START, null, null, null))).isNull();
	}
}

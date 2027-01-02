package io.github.sever0x.rascasse.replay.reader;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.event.RawEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StintTimeResolverTest {

	private static final String LAPS_FILE = "laps.jsonl.gz";
	private static final String STINTS_FILE = "stints.jsonl.gz";
	private static final Instant SESSION_START = Instant.parse("2023-09-17T12:00:00Z");
	private static final long SESSION_KEY = 9165;

	private static final Instant RUN_ID = Instant.parse("2026-09-06T09:00:00Z");

	private final ObjectMapper mapper = new ObjectMapper();
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final StintTimeResolver resolver = new StintTimeResolver(jsonReader);

	@Test
	void derivesStintTimeFromMatchingLapStart() throws IOException {
		stubLaps(
				"""
				{"driver_number":1,"lap_number":1,"date_start":"2023-09-17T13:00:00Z"}""",
				"""
				{"driver_number":1,"lap_number":20,"date_start":"2023-09-17T13:30:00Z","is_pit_out_lap":true}""");
		stubStints(
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""",
				"""
				{"driver_number":1,"stint_number":2,"lap_start":20}""");

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::type).containsOnly(StreamType.STINTS.id());
		assertThat(events).extracting(RawEvent::driverNumber).containsExactly(1, 1);
		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2023-09-17T13:00:00Z"), Instant.parse("2023-09-17T13:30:00Z"));
	}

	@Test
	void fallsBackToSessionStartForOutLapAndMissingLap() throws IOException {
		stubLaps(
				// lap 1 is the out-lap: no date_start, so it cannot anchor a stint
				"""
				{"driver_number":1,"lap_number":1,"date_start":null}""",
				"""
				{"driver_number":1,"lap_number":10,"date_start":"2023-09-17T13:20:00Z","is_pit_out_lap":true}""");
		stubStints(
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""",
				"""
				{"driver_number":1,"stint_number":2,"lap_start":10}""",
				// lap 99 does not exist
				"""
				{"driver_number":1,"stint_number":3,"lap_start":99}""");

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(SESSION_START, SESSION_START, Instant.parse("2023-09-17T13:20:00Z"));
	}

	@Test
	void resultIsSortedByEventTime() throws IOException {
		stubLaps(
				"""
				{"driver_number":1,"lap_number":1,"date_start":"2023-09-17T13:00:00Z"}""",
				"""
				{"driver_number":1,"lap_number":30,"date_start":"2023-09-17T14:00:00Z","is_pit_out_lap":true}""",
				"""
				{"driver_number":1,"lap_number":15,"date_start":"2023-09-17T13:30:00Z","is_pit_out_lap":true}""");
		// stints intentionally out of time order; resolve() must sort them
		stubStints(
				"""
				{"driver_number":1,"stint_number":3,"lap_start":30}""",
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""",
				"""
				{"driver_number":1,"stint_number":2,"lap_start":15}""");

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime)
				.containsExactly(
						Instant.parse("2023-09-17T13:00:00Z"),
						Instant.parse("2023-09-17T13:30:00Z"),
						Instant.parse("2023-09-17T14:00:00Z"));
	}

	@Test
	void stintTwoOrLaterStartsAtTheOutLap() throws IOException {
		// Monaco 2023, driver 1: lap 55 is the in-lap, lap 56 leaves the pit lane on intermediates.
		stubLaps(
				lap(1, 55, "2023-05-28T14:13:31.804000+00:00", 130.567),
				outLap(1, 56, "2023-05-28T14:15:42.427000+00:00", 106.131));
		stubStints(stint(1, 2, 55, "INTERMEDIATE"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2023-05-28T14:15:42.427Z"));
	}

	@Test
	void firstStintKeepsTheOldRule() throws IOException {
		stubLaps(
				lap(1, 1, "2023-05-28T13:03:03.926000+00:00", 84.594),
				lap(1, 2, "2023-05-28T13:04:28.519000+00:00", 79.367));
		stubStints(stint(1, 1, 1, "MEDIUM"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2023-05-28T13:03:03.926Z"));
	}

	@Test
	void missingOutLapFallsBackToLapStartPlusDuration() throws IOException {
		stubLaps(lap(1, 55, "2023-05-28T14:13:31.804000+00:00", 130.567));
		stubStints(stint(1, 2, 55, "INTERMEDIATE"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2023-05-28T14:15:42.371Z"));
	}

	@Test
	void lapStartThatIsTheOutLapNeedsNoLapAfterIt() throws IOException {
		// Practice 1, driver 77: the session ends inside lap 29, so there is no lap 30 and no duration.
		stubLaps(
				"""
				{"driver_number":77,"lap_number":29,"date_start":"2023-05-26T12:22:06.644000+00:00","lap_duration":null,"is_pit_out_lap":true}""");
		stubStints(stint(77, 5, 29, "MEDIUM"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2023-05-26T12:22:06.644Z"));
	}

	@Test
	void driverElevenFiveStintsMatchTheArchive() throws IOException {
		// Monaco 2023, driver 11: six stints, two of them with lap_start 1. Every stint after the
		// first starts at the lap after its lap_start: 2, 35, 54, 58, 71.
		stubLaps(
				lap(11, 1, "2023-05-28T13:03:03.926000+00:00", 118.53),
				outLap(11, 2, "2023-05-28T13:05:02.455000+00:00", 79.704),
				lap(11, 34, "2023-05-28T13:47:12.395000+00:00", 106.451),
				outLap(11, 35, "2023-05-28T13:48:58.877000+00:00", 79.581),
				lap(11, 53, "2023-05-28T14:12:47.696000+00:00", 115.544),
				outLap(11, 54, "2023-05-28T14:14:43.350000+00:00", 102.332),
				lap(11, 57, "2023-05-28T14:19:50.985000+00:00", 125.839),
				outLap(11, 58, "2023-05-28T14:21:57.248000+00:00", 105.989),
				lap(11, 70, "2023-05-28T14:41:44.055000+00:00", 118.066),
				outLap(11, 71, "2023-05-28T14:43:42.147000+00:00", 96.744));
		stubStints(
				stint(11, 1, 1, "MEDIUM"),
				stint(11, 2, 1, "HARD"),
				stint(11, 3, 34, "MEDIUM"),
				stint(11, 4, 53, "INTERMEDIATE"),
				stint(11, 5, 57, "WET"),
				stint(11, 6, 70, "INTERMEDIATE"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(event -> event.payload().get("stint_number").asInt())
				.containsExactly(1, 2, 3, 4, 5, 6);
		assertThat(events).extracting(RawEvent::eventTime)
				.containsExactly(
						Instant.parse("2023-05-28T13:03:03.926Z"),
						Instant.parse("2023-05-28T13:05:02.455Z"),
						Instant.parse("2023-05-28T13:48:58.877Z"),
						Instant.parse("2023-05-28T14:14:43.350Z"),
						Instant.parse("2023-05-28T14:21:57.248Z"),
						Instant.parse("2023-05-28T14:43:42.147Z"));
	}

	@Test
	void lapStartThatIsTheOutLapIsTheFirstLap() throws IOException {
		// Abu Dhabi 2026, driver 16: pits on lap 21, and lap_start 22 is already the out-lap.
		stubLaps(
				lap(16, 21, "2026-12-06T13:33:00+00:00", 92.0),
				outLap(16, 22, "2026-12-06T13:34:32+00:00", 105.0),
				lap(16, 23, "2026-12-06T13:36:17+00:00", 88.0));
		stubStints(stint(16, 2, 22, "HARD"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2026-12-06T13:34:32Z"));
		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(22);
		assertThat(events).extracting(RawEvent::stintPitStop).containsExactly(true);
	}

	@Test
	void stopsOnTwoLapsInARowTakeOneOutLapEach() throws IOException {
		// Both meanings of lap_start: for driver 1 it is the out-lap, for driver 2 the in-lap. The
		// stints come out of order, because the second one depends on the first.
		stubLaps(
				lap(1, 57, "2026-06-07T14:00:00Z", 80), outLap(1, 58, "2026-06-07T14:01:20Z", 80),
				outLap(1, 59, "2026-06-07T14:02:40Z", 80), lap(1, 60, "2026-06-07T14:04:00Z", 80),
				lap(2, 57, "2026-06-07T14:00:01Z", 80), outLap(2, 58, "2026-06-07T14:01:21Z", 80),
				outLap(2, 59, "2026-06-07T14:02:41Z", 80), lap(2, 60, "2026-06-07T14:04:01Z", 80));
		stubStints(stint(1, 3, 59, "WET"), stint(1, 2, 58, "HARD"), stint(2, 3, 58, "WET"), stint(2, 2, 57, "HARD"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::driverNumber).containsExactly(1, 2, 1, 2);
		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(58, 58, 59, 59);
		assertThat(events).extracting(RawEvent::stintPitStop).containsOnly(true);
	}

	@Test
	void aStopOnTheOutLapOfThePreviousStintStartsOnTheLapAfterIt() throws IOException {
		// lap_start names the in-lap. The driver pits on 57 and again on 58; lap 59 carries no flag.
		stubLaps(
				lap(1, 57, "2026-06-07T14:00:00Z", 80), outLap(1, 58, "2026-06-07T14:01:20Z", 80),
				lap(1, 59, "2026-06-07T14:02:40Z", 80));
		stubStints(stint(1, 2, 57, "HARD"), stint(1, 3, 58, "WET"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(58, 59);
		assertThat(events).extracting(RawEvent::eventTime)
				.containsExactly(Instant.parse("2026-06-07T14:01:20Z"), Instant.parse("2026-06-07T14:02:40Z"));
	}

	@Test
	void aStopOnTheOutLapOfThePreviousStintWithNoLapAfterItStartsOnTheLapNeverDriven() throws IOException {
		// lap_start names the in-lap. The driver pits on 57, again on 58, and the session ends.
		stubLaps(lap(1, 57, "2026-06-07T14:00:00Z", 80), outLap(1, 58, "2026-06-07T14:01:20Z", 80));
		stubStints(stint(1, 2, 57, "HARD"), stint(1, 3, 58, "WET"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(58, 59);
		assertThat(events).extracting(RawEvent::eventTime)
				.containsExactly(Instant.parse("2026-06-07T14:01:20Z"), Instant.parse("2026-06-07T14:02:40Z"));
	}

	@Test
	void anOutLapGoesToTheStintThatNamesItWhenTheStintBeforeHasNone() throws IOException {
		// Sepang 2026, driver 5: new tyres at the suspended start (lap 2), one stop (out-lap 3). The stop
		// of driver 1 shows that lap_start names the out-lap in this session.
		stubLaps(
				lap(5, 1, "2026-10-04T08:33:00.114000+00:00", 152.2),
				lap(5, 2, "2026-10-04T08:35:32.315000+00:00", 239.8),
				outLap(5, 3, "2026-10-04T08:39:32.286000+00:00", 114.5),
				lap(5, 4, "2026-10-04T08:41:26.836000+00:00", 110.2),
				outLap(1, 10, "2026-10-04T08:53:00.000000+00:00", 110.2),
				lap(1, 11, "2026-10-04T08:54:50.200000+00:00", 100.0));
		stubStints(stint(5, 2, 2, "INTERMEDIATE"), stint(5, 3, 3, "SOFT"), stint(1, 2, 10, "HARD"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(2, 3, 10);
		assertThat(events).extracting(RawEvent::stintPitStop).containsExactly(false, true, true);
	}

	@Test
	void anOutLapGoesToTheStintThatNamesItWhenTheDriverStopsOnThatLap() throws IOException {
		// As above, but the car retires on the out-lap: no lap follows it.
		stubLaps(
				lap(5, 2, "2026-10-04T08:35:32.315000+00:00", 239.8),
				outLap(5, 3, "2026-10-04T08:39:32.286000+00:00", 114.5),
				outLap(1, 10, "2026-10-04T08:53:00.000000+00:00", 110.2),
				lap(1, 11, "2026-10-04T08:54:50.200000+00:00", 100.0));
		stubStints(stint(5, 2, 2, "INTERMEDIATE"), stint(5, 3, 3, "SOFT"), stint(1, 2, 10, "HARD"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(2, 3, 10);
		assertThat(events).extracting(RawEvent::stintPitStop).containsExactly(false, true, true);
	}

	@Test
	void twoOutLapsInARowStayTwoStopsWhereLapStartNamesTheOutLap() throws IOException {
		// Drivers 3 and 4 show that lap_start names the out-lap. For driver 1 it is the in-lap.
		stubLaps(
				lap(1, 57, "2026-06-07T14:00:00Z", 80), outLap(1, 58, "2026-06-07T14:01:20Z", 80),
				outLap(1, 59, "2026-06-07T14:02:40Z", 80), lap(1, 60, "2026-06-07T14:04:00Z", 80),
				outLap(3, 70, "2026-06-07T14:20:00Z", 80), lap(3, 71, "2026-06-07T14:21:20Z", 80),
				outLap(4, 70, "2026-06-07T14:20:01Z", 80), lap(4, 71, "2026-06-07T14:21:21Z", 80));
		stubStints(stint(1, 2, 57, "HARD"), stint(1, 3, 58, "WET"), stint(3, 2, 70, "HARD"), stint(4, 2, 70, "HARD"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(58, 59, 70, 70);
		assertThat(events).extracting(RawEvent::stintPitStop).containsOnly(true);
	}

	@Test
	void aStintWithNoOutLapStartsOnLapStartAndIsNoPitStop() throws IOException {
		// Spa 2025, driver 1: OpenF1 splits the first stint at the suspended start. Neither lap is an
		// out-lap, and OpenF1 records no pit stop until lap 12.
		stubLaps(
				lap(1, 2, "2025-07-27T14:23:00Z", 173.359),
				lap(1, 3, "2025-07-27T14:25:53.359Z", 150));
		stubStints(stint(1, 2, 2, "INTERMEDIATE"));

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(2);
		assertThat(events).extracting(RawEvent::stintPitStop).containsExactly(false);
		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2025-07-27T14:23:00Z"));
	}

	@Test
	void fallsBackToSessionStartWhenNoLapsStream() throws IOException {
		stubStints(
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""");

		List<RawEvent> events = resolver.resolve(stints(), null, SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(SESSION_START);
	}

	@Test
	void aLaterStintWithNoLapOnRecordLeavesThePitStopUnknown() throws IOException {
		stubStints(stint(1, 1, 1, "MEDIUM"), stint(1, 2, 20, "HARD"));

		List<RawEvent> events = resolver.resolve(stints(), null, SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::stintFirstLap).containsExactly(1, 20);
		assertThat(events).extracting(RawEvent::stintPitStop).containsExactly(null, null);
	}

	private void stubLaps(String... lines) throws IOException {
		when(jsonReader.readLines(eq(LAPS_FILE))).thenReturn(toStream(lines));
	}

	private void stubStints(String... lines) throws IOException {
		when(jsonReader.readLines(eq(STINTS_FILE))).thenReturn(toStream(lines));
	}

	private static String lap(int driver, int lapNumber, String dateStart, double duration) {
		return """
				{"driver_number":%d,"lap_number":%d,"date_start":"%s","lap_duration":%s}""".formatted(driver, lapNumber, dateStart, duration);
	}

	private static String outLap(int driver, int lapNumber, String dateStart, double duration) {
		return lap(driver, lapNumber, dateStart, duration).replace("}", ",\"is_pit_out_lap\":true}");
	}

	private static String stint(int driver, int stintNumber, int lapStart, String compound) {
		return """
				{"driver_number":%d,"stint_number":%d,"lap_start":%d,"compound":"%s"}""".formatted(driver, stintNumber, lapStart, compound);
	}

	private Stream<JsonNode> toStream(String... lines) {
		return Stream.of(lines).map(mapper::readTree);
	}

	private ResolvedStream laps() {
		return new ResolvedStream(StreamType.LAPS, List.of(LAPS_FILE));
	}

	private ResolvedStream stints() {
		return new ResolvedStream(StreamType.STINTS, List.of(STINTS_FILE));
	}
}

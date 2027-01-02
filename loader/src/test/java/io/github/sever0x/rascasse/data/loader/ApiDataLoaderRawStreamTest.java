package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.StubbedApi;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.ExpectedCount;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.List;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.anything;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

/**
 * Pins what the loader writes for a stream: the records of the API answer as they came, in event-time
 * order. Replay merges the archived streams by time and never sorts them itself, and a field or a
 * type lost here cannot be restored without downloading the session again.
 *
 * <p>The stub sits under the real {@link RestTemplate}, so each record travels the whole path from the
 * HTTP body to the gzipped line. An endpoint the test does not stub answers 404, as OpenF1 does for
 * "no data".
 */
class ApiDataLoaderRawStreamTest {

	private static final String BUCKET = "test-bucket";

	private static final String SESSION_PREFIX = "year=2023/meeting=1210_monaco_grand_prix/session=9094_race/";

	private static final String MEETING = """
			{"meeting_key":1210,"meeting_name":"Monaco Grand Prix","year":2023}""";

	/** Five minutes long: with 4-minute parts and 2-minute windows it gives two parts and three windows. */
	private static final String SESSION = """
			{"session_key":9094,"session_type":"Race","session_name":"Race","meeting_key":1210,"year":2023,\
			"date_start":"2023-05-28T13:00:00+00:00","date_end":"2023-05-28T13:05:00+00:00"}""";

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final RestTemplate restTemplate = new RestTemplate();

	private final MockRestServiceServer server = MockRestServiceServer.bindTo(restTemplate).ignoreExpectOrder(true).build();

	@Test
	void archivedRecordEqualsTheApiRecord() {
		String weather = """
				{"date":"2023-05-28T13:00:10.589000+00:00","session_key":9094,"humidity":32.1,"rainfall":0,"pressure":1016.5}""";
		String control = """
				{"date":"2023-05-28T13:00:01+00:00","qualifying_phase":1,"flag":null,"message":"R\u00c4IKK\u00d6NEN","not_in_any_model":{"a":[1,null]}}""";
		answer("weather", weather);
		answer("race_control", control);

		load();

		assertThat(archived("weather.jsonl.gz")).containsExactly(weather);
		assertThat(archived("race_control.jsonl.gz")).containsExactly(control);
	}

	/** In 2026 OpenF1 sends a flag stamped to the second after the status record of the same second. */
	@Test
	void raceControlIsWrittenInEventTimeOrder() {
		String started = """
				{"date":"2023-05-28T14:03:54.054000+00:00","category":"SessionStatus","message":"SESSION STARTED"}""";
		String green = """
				{"date":"2023-05-28T14:03:54+00:00","category":"Flag","message":"GREEN LIGHT - PIT EXIT OPEN"}""";
		answer("race_control", started, green);

		load();

		assertThat(archived("race_control.jsonl.gz")).containsExactly(green, started);
	}

	/** As text the two times sort the other way round. */
	@Test
	void timesAreComparedAsInstantsNotAsText() {
		String later = "{\"date\":\"2023-05-28T13:30:00+00:00\",\"message\":\"later\"}";
		String earlier = "{\"date\":\"2023-05-28T15:00:00+02:00\",\"message\":\"earlier\"}";
		answer("race_control", later, earlier);

		load();

		assertThat(archived("race_control.jsonl.gz")).containsExactly(earlier, later);
	}

	/** A stream missing here is never requested, and the session still reads as complete. */
	@Test
	void theManifestListsEveryStreamTheApiServesInIngestionOrder() {
		answer("session_result", "{\"position\":1,\"driver_number\":1}");
		load();

		SessionManifest manifest = objectMapper.readValue(
				blobStore.getObject(BUCKET, SESSION_PREFIX + "_manifest.json"), SessionManifest.class);
		assertThat(manifest.ingest().complete()).isTrue();
		assertThat(manifest.streams()).extracting(SessionManifest.StreamEntry::name).containsExactly(
				"sessions", "drivers", "weather", "stints", "race_control", "position", "intervals", "laps", "pit",
				"starting_grid", "session_result", "team_radio", "overtakes", "championship_drivers",
				"championship_teams", "car_data", "location");
	}

	@Test
	void recordsWithoutTimeGoFirstAndEqualTimesKeepTheirOrder() {
		String late = lap(1, "\"2023-05-28T13:02:00.500000+00:00\"");
		String firstWithoutTime = lap(2, "null");
		String firstOfPair = lap(4, "\"2023-05-28T13:01:00+00:00\"");
		String secondOfPair = lap(3, "\"2023-05-28T13:01:00+00:00\"");
		String secondWithoutTime = lap(5, "null");
		answer("laps", late, firstWithoutTime, firstOfPair, secondOfPair, secondWithoutTime);

		load();

		assertThat(archived("laps.jsonl.gz"))
				.containsExactly(firstWithoutTime, secondWithoutTime, firstOfPair, secondOfPair, late);
	}

	/** Without an event time there is nothing to sort by, so the order of the API stays. */
	@Test
	void aStreamWithoutATimestampFieldKeepsTheApiOrder() {
		String second = "{\"driver_number\":44,\"stint_number\":2}";
		String first = "{\"driver_number\":1,\"stint_number\":1}";
		answer("stints", second, first);

		load();

		assertThat(archived("stints.jsonl.gz")).containsExactly(second, first);
	}

	@Test
	void eachCarDataPartIsSorted() {
		answerWindow("2023-05-28T13:00:00Z", carData("13:01:30"), carData("13:00:30"));
		answerWindow("2023-05-28T13:02:00Z", carData("13:03:30"), carData("13:02:30"));
		answerWindow("2023-05-28T13:04:00Z", carData("13:04:40"), carData("13:04:20"));

		load();

		assertThat(archived("car_data/part-000.jsonl.gz"))
				.containsExactly(carData("13:00:30"), carData("13:01:30"), carData("13:02:30"), carData("13:03:30"));
		assertThat(archived("car_data/part-001.jsonl.gz")).containsExactly(carData("13:04:20"), carData("13:04:40"));
	}

	private static String lap(int driver, String dateStart) {
		return "{\"driver_number\":%d,\"lap_number\":1,\"date_start\":%s}".formatted(driver, dateStart);
	}

	private static String carData(String time) {
		return "{\"date\":\"2023-05-28T%s.123000+00:00\",\"driver_number\":1,\"drs\":null,\"speed\":280}".formatted(time);
	}

	private void answer(String endpoint, String... records) {
		answerQuery(endpoint, "", records);
	}

	private void answerWindow(String from, String... records) {
		answerQuery("car_data", "date>=" + from, records);
	}

	private void answerQuery(String endpoint, String queryPart, String... records) {
		server.expect(ExpectedCount.manyTimes(), request -> {
			assertThat(request.getURI().getPath()).isEqualTo("/v1/" + endpoint);
			assertThat(request.getURI().getQuery()).contains(queryPart);
		}).andRespond(withSuccess(("[" + String.join(",", records) + "]").getBytes(StandardCharsets.UTF_8),
				MediaType.APPLICATION_JSON));
	}

	private void load() {
		answer("meetings", MEETING);
		answer("sessions", SESSION);
		server.expect(ExpectedCount.manyTimes(), anything()).andRespond(withStatus(HttpStatus.NOT_FOUND));

		IngestionProperties properties = new IngestionProperties();
		properties.setBucket(BUCKET);
		properties.setYear(2023);
		properties.setMeetingKeys(List.of(1210L));
		properties.setPartDurationMinutes(4);
		properties.setWindowDurationMinutes(2);
		StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();
		new ApiDataLoader(StubbedApi.retrieverOver(restTemplate), blobStore, new TelemetrySerializer(objectMapper),
				storageKeyBuilder, objectMapper, properties, new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper), Clock.systemUTC())
				.load();
	}

	private List<String> archived(String file) {
		try (GZIPInputStream in = new GZIPInputStream(blobStore.getObject(BUCKET, SESSION_PREFIX + file))) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
		} catch (IOException e) {
			throw new IllegalStateException("Could not read back " + file, e);
		}
	}
}

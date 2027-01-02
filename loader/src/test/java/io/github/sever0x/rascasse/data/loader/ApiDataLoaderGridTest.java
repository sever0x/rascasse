package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Meeting;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Pins where the starting grid of a session comes from. OpenF1 keeps the grid under the key of the
 * qualifying that set it and answers 404 for the race, so a race archived by its own key has none.
 */
class ApiDataLoaderGridTest {

	private static final String BUCKET = "test-bucket";

	private static final long MEETING_KEY = 1308L;

	private static final String MEETING = "year=2026/meeting=1308_bahrain/";

	private static final OffsetDateTime FRIDAY = OffsetDateTime.parse("2026-10-02T12:00:00+00:00");

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();

	private final ApiRetriever apiRetriever = mock(ApiRetriever.class);

	private final IngestionProperties properties = new IngestionProperties();

	@BeforeEach
	void setUp() {
		properties.setBucket(BUCKET);
		properties.setYear(2026);
		properties.setPartDurationMinutes(10);
		properties.setWindowDurationMinutes(2);
		Meeting meeting = new Meeting(MEETING_KEY, "Bahrain", "Bahrain", "Sakhir", 1, "BRN", "Bahrain", null, 1, "Sakhir",
				"permanent", null, null, "03:00:00", FRIDAY.toString(), FRIDAY.plusDays(2).toString(), 2026, false);
		doReturn(List.of(meeting)).when(apiRetriever).getMeetings(2026);
		doReturn(List.of(objectMapper.createObjectNode().put("position", 1)))
				.when(apiRetriever).fetch(eq(StreamType.SESSION_RESULT), anyLong());
	}

	@Test
	void raceGridIsCopiedFromTheArchivedQualifying() throws IOException {
		sessions(session(11730L, "Qualifying", 1), session(11731L, "Race", 2));
		gridOf(11730L, 2);

		load();

		verify(apiRetriever, times(1)).fetch(eq(StreamType.STARTING_GRID), anyLong());
		verify(apiRetriever).fetch(StreamType.STARTING_GRID, 11730L);
		assertThat(bytes("session=11731_race/starting_grid.jsonl.gz"))
				.isEqualTo(bytes("session=11730_qualifying/starting_grid.jsonl.gz"));
		assertThat(grid("session=11731_race")).get().satisfies(entry -> {
			assertThat(entry.records()).isEqualTo(2);
			assertThat(entry.file()).isEqualTo("starting_grid.jsonl.gz");
		});
	}

	@Test
	void sprintGridComesFromSprintQualifying() {
		sessions(session(11344L, "Sprint Qualifying", 0), session(11348L, "Sprint", 1), session(11350L, "Qualifying", 2));
		gridOf(11344L, 3);
		gridOf(11350L, 2);

		load();

		assertThat(grid("session=11348_sprint")).get().extracting(StreamEntry::records).isEqualTo(3L);
		verify(apiRetriever, never()).fetch(StreamType.STARTING_GRID, 11348L);
	}

	@Test
	void pairIsFoundEvenWhenQualifyingIsNotInSessionNames() {
		sessions(session(11730L, "Qualifying", 1), session(11731L, "Race", 2));
		gridOf(11730L, 2);
		properties.setSessionNames(List.of("Race"));

		load();

		verify(apiRetriever).fetch(StreamType.STARTING_GRID, 11730L);
		verify(apiRetriever, never()).fetch(StreamType.STARTING_GRID, 11731L);
		assertThat(grid("session=11731_race")).get().extracting(StreamEntry::records).isEqualTo(2L);
	}

	@Test
	void practiceRequestsNoGrid() {
		sessions(session(11725L, "Practice 1", 0));

		load();

		verify(apiRetriever, never()).fetch(eq(StreamType.STARTING_GRID), anyLong());
		assertThat(grid("session=11725_practice_1")).isEmpty();
	}

	@Test
	void missingPairWritesAnEmptyGridAndCompletesTheSession() {
		sessions(cancelled(session(11730L, "Qualifying", 1)), session(11731L, "Race", 2));
		gridOf(11730L, 2);

		load();

		verify(apiRetriever, never()).fetch(eq(StreamType.STARTING_GRID), anyLong());
		assertThat(grid("session=11731_race")).get().extracting(StreamEntry::records).isEqualTo(0L);
		assertThat(manifest("session=11731_race").ingest().complete()).isTrue();
	}

	@Test
	void sessionsStreamIsWrittenFirstWithOneRecord() {
		sessions(session(11731L, "Race", 2));
		doReturn(List.of(objectMapper.createObjectNode().put("session_name", "Race").put("year", 2026)))
				.when(apiRetriever).fetch(StreamType.SESSIONS, 11731L);

		load();

		assertThat(manifest("session=11731_race").streams().getFirst()).satisfies(entry -> {
			assertThat(entry.name()).isEqualTo("sessions");
			assertThat(entry.records()).isEqualTo(1);
			assertThat(entry.file()).isEqualTo("sessions.jsonl.gz");
		});
	}

	private void load() {
		new ApiDataLoader(apiRetriever, blobStore, new TelemetrySerializer(objectMapper), storageKeyBuilder, objectMapper,
				properties, new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper), Clock.systemUTC())
				.load();
	}

	private void gridOf(long sessionKey, int cars) {
		List<JsonNode> rows = IntStream.rangeClosed(1, cars)
				.mapToObj(place -> (JsonNode) objectMapper.createObjectNode().put("position", place)
						.put("driver_number", place).put("session_key", sessionKey))
				.toList();
		doReturn(rows).when(apiRetriever).fetch(StreamType.STARTING_GRID, sessionKey);
	}

	private Optional<StreamEntry> grid(String session) {
		return manifest(session).streams().stream().filter(entry -> "starting_grid".equals(entry.name())).findFirst();
	}

	private SessionManifest manifest(String session) {
		return objectMapper.readValue(blobStore.getObject(BUCKET, MEETING + session + "/_manifest.json"), SessionManifest.class);
	}

	private byte[] bytes(String file) throws IOException {
		return blobStore.getObject(BUCKET, MEETING + file).readAllBytes();
	}

	private void sessions(Session... sessions) {
		doReturn(List.of(sessions)).when(apiRetriever).getSessionsByMeeting(2026, MEETING_KEY);
	}

	private static Session session(long key, String name, int day) {
		OffsetDateTime start = FRIDAY.plusDays(day);
		return new Session(key, name, name, start, start.plusMinutes(5), MEETING_KEY, 1L, "Sakhir", 1L, "BRN",
				"Bahrain", "Sakhir", "03:00:00", 2026, false);
	}

	private static Session cancelled(Session s) {
		return new Session(s.sessionKey(), s.sessionType(), s.sessionName(), s.dateStart(), s.dateEnd(), s.meetingKey(),
				s.circuitKey(), s.circuitShortName(), s.countryKey(), s.countryCode(), s.countryName(), s.location(),
				s.gmtOffset(), s.year(), true);
	}
}

package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.index.SessionIndexReader;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.IngestInfo;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.SessionInfo;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.TimeRange;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * The two repairs of an archive written before the loader knew the {@code sessions} stream and the
 * grid of a race. They work on locked meetings and complete sessions, which the load never opens again.
 */
class SessionBackfillerTest {

	private static final String BUCKET = "test-bucket";

	private static final String MEETING = "year=2023/meeting=1210_monaco_grand_prix";

	private static final String QUALIFYING = MEETING + "/session=9090_qualifying";

	private static final String RACE = MEETING + "/session=9094_race";

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();

	private final TelemetrySerializer serializer = new TelemetrySerializer(objectMapper);

	private final ApiRetriever apiRetriever = mock(ApiRetriever.class);

	private final IngestionProperties properties = new IngestionProperties();

	private final SessionBackfiller backfiller = new SessionBackfiller(new ArchiveEditor(blobStore, storageKeyBuilder,
			new SessionIndexReader(blobStore, storageKeyBuilder, objectMapper), objectMapper), apiRetriever, serializer, properties);

	@BeforeEach
	void writeALockedMeeting() {
		properties.setBucket(BUCKET);
		byte[] grid = serializer.toJsonlGzip(List.of(row(1, 1), row(2, 14), row(3, 31)));
		put(QUALIFYING + "/starting_grid.jsonl.gz", grid);
		put(QUALIFYING + "/_manifest.json", manifest(9090, "Qualifying",
				List.of(entry(StreamType.DRIVERS, 20, 1539), entry(StreamType.STARTING_GRID, 3, grid.length), entry(StreamType.LAPS, 420, 9))));
		put(RACE + "/_manifest.json", manifest(9094, "Race",
				List.of(entry(StreamType.DRIVERS, 20, 1539), entry(StreamType.STARTING_GRID, 0, 0), entry(StreamType.LAPS, 1516, 9))));
		put(MEETING + "/.lock", new byte[]{1});
		new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper).reindex(BUCKET);

		for (long key : List.of(9090L, 9094L)) {
			doReturn(List.of(objectMapper.createObjectNode().put("session_key", key).put("year", 2023)))
					.when(apiRetriever).fetch(StreamType.SESSIONS, key);
		}
	}

	@Test
	void addsSessionsStreamAndKeepsEveryOtherByte() {
		Map<String, String> before = archive();

		backfiller.backfillSessions();

		Map<String, String> after = archive();
		assertThat(after.keySet()).containsAll(before.keySet()).hasSize(before.size() + 2)
				.contains(RACE + "/sessions.jsonl.gz", QUALIFYING + "/sessions.jsonl.gz");
		before.forEach((key, content) -> {
			if (key.endsWith("_manifest.json")) {
				// The new entry goes after the last one, so everything up to the end of that entry is unchanged.
				assertThat(after.get(key)).startsWith(content.substring(0, content.lastIndexOf("} ]") + 1));
			} else {
				assertThat(after.get(key)).as(key).isEqualTo(content);
			}
		});
		assertThat(streams(RACE)).extracting(StreamEntry::name).containsExactly("drivers", "starting_grid", "laps", "sessions");
		assertThat(streams(RACE).getLast().records()).isEqualTo(1);
	}

	@Test
	void rewritesRaceGridFromQualifying() {
		backfiller.backfillRaceGrid();

		verifyNoInteractions(apiRetriever);
		assertThat(archive().get(RACE + "/starting_grid.jsonl.gz")).isEqualTo(archive().get(QUALIFYING + "/starting_grid.jsonl.gz"));
		assertThat(streams(RACE)).extracting(StreamEntry::name).containsExactly("drivers", "starting_grid", "laps");
		assertThat(streams(RACE).get(1).records()).isEqualTo(3);
		assertThat(streams(QUALIFYING).get(1).records()).isEqualTo(3);
	}

	/** The key and the name put the other meeting first in the index. */
	@Test
	void theGridComesFromTheQualifyingOfTheSameMeeting() {
		String other = "year=2023/meeting=1207_azerbaijan_grand_prix/session=9063_qualifying";
		byte[] grid = serializer.toJsonlGzip(List.of(row(1, 16)));
		put(other + "/starting_grid.jsonl.gz", grid);
		put(other + "/_manifest.json", objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(new SessionManifest(1,
				new SessionInfo(9063, 1207L, 2023, "Azerbaijan", "Baku", "Azerbaijan Grand Prix", "Qualifying", "Qualifying",
						"2023-04-28T13:00Z", "2023-04-28T14:00Z"),
				new IngestInfo("api.openf1.org/v1", "2026-06-13T16:38:52.965394Z", true),
				new TimeRange("2023-04-28T13:00Z", "2023-04-28T14:00Z"), List.of(entry(StreamType.STARTING_GRID, 1, grid.length)))));
		new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper).reindex(BUCKET);

		backfiller.backfillRaceGrid();

		assertThat(streams(RACE).get(1).records()).isEqualTo(3);
	}

	@Test
	void secondRunWritesTheSameBytesAndCallsNoApi() {
		backfiller.backfillSessions();
		backfiller.backfillRaceGrid();
		Map<String, String> first = archive();
		clearInvocations(apiRetriever);

		backfiller.backfillSessions();
		backfiller.backfillRaceGrid();

		assertThat(archive()).isEqualTo(first);
		verifyNoInteractions(apiRetriever);
	}

	@Test
	void neverTouchesLocks() {
		backfiller.backfillSessions();
		backfiller.backfillRaceGrid();

		assertThat(blobStore.list(BUCKET, "")).filteredOn(key -> key.endsWith(".lock")).containsExactly(MEETING + "/.lock");
	}

	@Test
	void aRaceWithoutAnArchivedQualifyingAsksTheApiForItsKey() {
		blobStore.delete(BUCKET, QUALIFYING + "/_manifest.json");
		new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper).reindex(BUCKET);
		OffsetDateTime start = OffsetDateTime.parse("2023-05-27T14:00:00+00:00");
		doReturn(List.of(new Session(9090L, "Qualifying", "Qualifying", start, start.plusHours(1), 1210L, 22L, "Monte Carlo",
				114L, "MON", "Monaco", "Monte Carlo", "02:00:00", 2023, false)))
				.when(apiRetriever).getSessionsByMeeting(2023, 1210L);
		doReturn(List.of(row(1, 1), row(2, 14))).when(apiRetriever).fetch(StreamType.STARTING_GRID, 9090L);

		backfiller.backfillRaceGrid();

		assertThat(streams(RACE).get(1).records()).isEqualTo(2);
	}

	/** A 404 must not leave an entry behind: it would mark the stream as done for every later run. */
	@Test
	void anEmptyAnswerLeavesTheManifestAsItWas() {
		doReturn(List.of()).when(apiRetriever).fetch(eq(StreamType.SESSIONS), anyLong());
		Map<String, String> before = archive();

		backfiller.backfillSessions();

		assertThat(archive()).isEqualTo(before);
	}

	@Test
	void eitherFlagRunsItsRepairAndKeepsTheLoadOff() {
		SessionBackfiller mocked = mock(SessionBackfiller.class);
		ApiDataLoader loader = mock(ApiDataLoader.class);
		ApplicationContextRunner runner = new ApplicationContextRunner()
				.withBean(SessionBackfiller.class, () -> mocked)
				.withBean(ApiDataLoader.class, () -> loader)
				.withUserConfiguration(BackfillRunners.class, LoaderRunner.class);

		runner.run(context -> assertThat(context).getBeans(CommandLineRunner.class).hasSize(1).containsKey("loaderRunner"));
		runner.withPropertyValues("loader.backfill.sessions=true").run(context -> {
			assertThat(context).doesNotHaveBean(LoaderRunner.class);
			context.getBean(CommandLineRunner.class).run();
			verify(mocked).backfillSessions();
			verify(mocked, never()).backfillRaceGrid();
		});
		runner.withPropertyValues("loader.backfill.race-grid=true").run(context -> {
			assertThat(context).doesNotHaveBean(LoaderRunner.class);
			context.getBean(CommandLineRunner.class).run();
			verify(mocked).backfillRaceGrid();
		});
	}

	private JsonNode row(int position, int driver) {
		return objectMapper.createObjectNode().put("position", position).put("driver_number", driver).put("session_key", 9090);
	}

	private List<StreamEntry> streams(String session) {
		return objectMapper.readValue(blobStore.getObject(BUCKET, session + "/_manifest.json"), SessionManifest.class).streams();
	}

	/** Every blob of the archive, one character per byte. */
	private Map<String, String> archive() {
		Map<String, String> content = new TreeMap<>();
		for (String key : blobStore.list(BUCKET, "")) {
			try {
				content.put(key, new String(blobStore.getObject(BUCKET, key).readAllBytes(), StandardCharsets.ISO_8859_1));
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		return content;
	}

	private byte[] manifest(long sessionKey, String name, List<StreamEntry> streams) {
		return objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(new SessionManifest(1,
				new SessionInfo(sessionKey, 1210L, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix", name, name,
						"2023-05-28T13:00Z", "2023-05-28T15:00Z"),
				new IngestInfo("api.openf1.org/v1", "2026-06-13T16:38:52.965394Z", true),
				new TimeRange("2023-05-28T12:01:04.961Z", "2023-05-28T14:57:10.585Z"), streams));
	}

	private static StreamEntry entry(StreamType type, long records, long size) {
		return new StreamEntry(type.id(), type.name(), type.partitionKey().field(), type.timestampField(),
				type.role().name(), records, size, type.id() + ".jsonl.gz", null);
	}

	private void put(String key, byte[] bytes) {
		blobStore.putObject(BUCKET, key, new ByteArrayInputStream(bytes), bytes.length);
	}
}

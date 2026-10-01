package io.github.sever0x.opentelemetry.data.loader;

import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.IngestInfo;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.SessionInfo;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.StreamEntry.Chunk;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.TimeRange;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * The derive step: from a session's championship standings it writes the standings as they stood
 * before the session, and adds the two streams to the session's manifest. It works on an archive the
 * loader already finished - every meeting locked - and reads only the archive.
 */
class ChampionshipBeforeDeriverTest {

	private static final String BUCKET = "test-bucket";

	private static final String MEETING = "year=2023/meeting=1210_monaco_grand_prix";

	private static final String RACE = MEETING + "/session=9094_race";

	private static final String PRACTICE = MEETING + "/session=9087_practice_1";

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();

	private final TelemetrySerializer serializer = new TelemetrySerializer(objectMapper);

	private final ChampionshipBeforeDeriver deriver = new ChampionshipBeforeDeriver(blobStore, storageKeyBuilder,
			new SessionIndexReader(blobStore, storageKeyBuilder, objectMapper), serializer, objectMapper);

	@BeforeEach
	void writeALockedMeetingWithARaceAndAPractice() {
		put(RACE + "/championship_drivers.jsonl.gz", serializer.toJsonlGzip(List.of(
				Map.of("meeting_key", 1210, "session_key", 9094, "driver_number", 1, "position_start", 1,
						"position_current", 1, "points_start", 119.0, "points_current", 144.0),
				Map.of("meeting_key", 1210, "session_key", 9094, "driver_number", 11, "position_start", 2,
						"position_current", 2, "points_start", 105.0, "points_current", 105.0))));
		put(RACE + "/championship_teams.jsonl.gz", serializer.toJsonlGzip(List.of(
				Map.of("meeting_key", 1210, "session_key", 9094, "team_name", "Red Bull Racing", "position_start", 1,
						"position_current", 1, "points_start", 224.0, "points_current", 249.0))));
		put(RACE + "/_manifest.json", manifest(9094, "Race", List.of(
				entry(StreamType.DRIVERS, 20, 1539),
				entry(StreamType.CHAMPIONSHIP_DRIVERS, 2, 300),
				entry(StreamType.CHAMPIONSHIP_TEAMS, 1, 200),
				new StreamEntry("car_data", "CAR_DATA", "driver_number", "date", "TIMESERIES", 10, 100, null,
						List.of(new Chunk("car_data/part-000.jsonl.gz", 10, 100, "2023-05-28T12:00Z", "2023-05-28T12:10Z"))))));
		// OpenF1 has no standings for a practice: the loader records the stream with no records and writes no file.
		put(PRACTICE + "/_manifest.json", manifest(9087, "Practice 1", List.of(entry(StreamType.DRIVERS, 20, 1500),
				entry(StreamType.CHAMPIONSHIP_DRIVERS, 0, 0), entry(StreamType.CHAMPIONSHIP_TEAMS, 0, 0))));
		put(MEETING + "/.lock", new byte[0]);
		put(".lock", new byte[0]);
		new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper).reindex(BUCKET);
	}

	@Test
	void deriveStepDoesNotRunUnlessThePropertyIsSet() {
		ChampionshipBeforeDeriver mocked = mock(ChampionshipBeforeDeriver.class);
		IngestionProperties properties = new IngestionProperties();
		properties.setBucket(BUCKET);
		ApplicationContextRunner runner = new ApplicationContextRunner()
				.withBean(ChampionshipBeforeDeriver.class, () -> mocked)
				.withBean(IngestionProperties.class, () -> properties)
				.withUserConfiguration(DeriveRunner.class);

		runner.run(context -> assertThat(context).doesNotHaveBean(DeriveRunner.class));
		runner.withPropertyValues("loader.derive.championship-before=false")
				.run(context -> assertThat(context).doesNotHaveBean(DeriveRunner.class));
		runner.withPropertyValues("loader.derive.championship-before=true").run(context -> {
			assertThat(context).hasSingleBean(DeriveRunner.class);
			context.getBean(DeriveRunner.class).run();
			verify(mocked).derive(BUCKET);
		});
	}

	@Test
	void deriveStepRunsOnAnArchiveWhoseMeetingIsLocked() {
		deriver.derive(BUCKET);

		assertThat(blobStore.exists(BUCKET, RACE + "/championship_drivers_before.jsonl.gz")).isTrue();
		assertThat(blobStore.exists(BUCKET, RACE + "/championship_teams_before.jsonl.gz")).isTrue();
		assertThat(streamNames(RACE)).endsWith("championship_drivers_before", "championship_teams_before");
		// The locks stay as they were: the step neither checks nor writes them.
		assertThat(blobStore.list(BUCKET, "")).filteredOn(key -> key.endsWith(".lock"))
				.containsExactly(".lock", MEETING + "/.lock");
	}

	@Test
	void manifestKeepsEveryOtherEntryByteForByte() {
		String before = text(RACE + "/_manifest.json");

		deriver.derive(BUCKET);

		String after = text(RACE + "/_manifest.json");
		// The new entries go after the last one, so everything up to the end of that entry is unchanged.
		int lastEntryEnd = before.lastIndexOf("} ]");
		assertThat(after).startsWith(before.substring(0, lastEntryEnd + 1));
		JsonNode was = objectMapper.readTree(before);
		JsonNode now = objectMapper.readTree(after);
		assertThat(now.get("ingest")).isEqualTo(was.get("ingest"));
		assertThat(now.get("session")).isEqualTo(was.get("session"));
		assertThat(now.get("timeRange")).isEqualTo(was.get("timeRange"));
		JsonNode drivers = now.get("streams").get(4);
		assertThat(drivers.get("name").asString()).isEqualTo("championship_drivers_before");
		assertThat(drivers.get("type").asString()).isEqualTo("CHAMPIONSHIP_DRIVERS_BEFORE");
		assertThat(drivers.get("partitionKey").asString()).isEqualTo("session_key");
		assertThat(drivers.get("role").asString()).isEqualTo("STATIC");
		assertThat(drivers.get("records").asLong()).isEqualTo(2);
		assertThat(drivers.get("file").asString()).isEqualTo("championship_drivers_before.jsonl.gz");
		assertThat(drivers.get("sizeBytes").asLong())
				.isEqualTo(bytes(RACE + "/championship_drivers_before.jsonl.gz").length);
		// A session without standings is left alone.
		assertThat(streamNames(PRACTICE)).containsExactly("drivers", "championship_drivers", "championship_teams");
		assertThat(blobStore.list(BUCKET, PRACTICE)).containsExactly(PRACTICE + "/_manifest.json");
	}

	@Test
	void beforeFilesCarryOnlyStartValues() {
		deriver.derive(BUCKET);

		assertThat(blobStore.list(BUCKET, RACE)).contains(RACE + "/championship_drivers_before.jsonl.gz",
				RACE + "/championship_teams_before.jsonl.gz");

		assertThat(lines(RACE + "/championship_drivers_before.jsonl.gz")).containsExactly(
				"{\"driver_number\":1,\"position_start\":1,\"points_start\":119.0}",
				"{\"driver_number\":11,\"position_start\":2,\"points_start\":105.0}");
		assertThat(lines(RACE + "/championship_teams_before.jsonl.gz")).containsExactly(
				"{\"team_name\":\"Red Bull Racing\",\"position_start\":1,\"points_start\":224.0}");
	}

	@Test
	void rerunningTheStepIsIdempotent() {
		deriver.derive(BUCKET);
		assertThat(streamNames(RACE)).contains("championship_drivers_before", "championship_teams_before");
		byte[] manifest = bytes(RACE + "/_manifest.json");
		byte[] drivers = bytes(RACE + "/championship_drivers_before.jsonl.gz");
		byte[] teams = bytes(RACE + "/championship_teams_before.jsonl.gz");

		deriver.derive(BUCKET);

		assertThat(bytes(RACE + "/_manifest.json")).isEqualTo(manifest);
		assertThat(bytes(RACE + "/championship_drivers_before.jsonl.gz")).isEqualTo(drivers);
		assertThat(bytes(RACE + "/championship_teams_before.jsonl.gz")).isEqualTo(teams);
		assertThat(streamNames(RACE)).containsExactly("drivers", "championship_drivers", "championship_teams", "car_data",
				"championship_drivers_before", "championship_teams_before");
	}

	private static StreamEntry entry(StreamType type, long records, long sizeBytes) {
		return new StreamEntry(type.id(), type.name(), type.partitionKey().field(), type.timestampField(),
				type.role().name(), records, sizeBytes, type.id() + ".jsonl.gz", null);
	}

	private byte[] manifest(long sessionKey, String sessionName, List<StreamEntry> streams) {
		SessionManifest manifest = new SessionManifest(SessionManifest.CURRENT_VERSION,
				new SessionInfo(sessionKey, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix", sessionName,
						sessionName, "2023-05-28T13:00Z", "2023-05-28T15:00Z"),
				new IngestInfo("api.openf1.org/v1", "2026-06-13T16:38:52.965394Z", true),
				new TimeRange("2023-05-28T12:01:04.961Z", "2023-05-28T14:57:10.585Z"),
				streams);
		return objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
	}

	private List<String> streamNames(String session) {
		List<String> names = new ArrayList<>();
		objectMapper.readTree(bytes(session + "/_manifest.json")).get("streams")
				.forEach(stream -> names.add(stream.get("name").asString()));
		return names;
	}

	private List<String> lines(String key) {
		try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(bytes(key)))) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private String text(String key) {
		return new String(bytes(key), StandardCharsets.UTF_8);
	}

	private byte[] bytes(String key) {
		try (InputStream in = blobStore.getObject(BUCKET, key)) {
			return in.readAllBytes();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private void put(String key, byte[] bytes) {
		blobStore.putObject(BUCKET, key, new ByteArrayInputStream(bytes), bytes.length);
	}
}

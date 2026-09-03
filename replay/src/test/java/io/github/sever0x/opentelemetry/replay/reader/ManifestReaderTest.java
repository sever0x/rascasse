package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ManifestReaderTest {

	private static final String BUCKET = "f1-telemetry-raw";
	private static final long SESSION_KEY = 9094;
	private static final String PATH = "year=2023/meeting=1210_monaco_grand_prix/session=9094_race";

	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final BlobStore blobStore = mock(BlobStore.class);
	private final ReplayProperties properties = new ReplayProperties();

	private ManifestReader reader;

	@BeforeEach
	void setUp() {
		properties.setBucket(BUCKET);
		properties.setSessionKey(SESSION_KEY);
		reader = new ManifestReader(properties, sessionIndexReader, new ObjectMapper(), blobStore);
		when(sessionIndexReader.findSession(BUCKET, SESSION_KEY)).thenReturn(Optional.of(entry()));
	}

	@Test
	void resolvesChunkedAndSimpleStreamsAndSkipsEmptyOnes() {
		stubManifest(manifest("\"2023-05-28T13:00:00Z\"", "\"2023-05-28T12:01:04.961Z\""));

		ResolvedManifest manifest = reader.readForSession(SESSION_KEY);

		assertThat(manifest.sessionKey()).isEqualTo(SESSION_KEY);
		assertThat(manifest.streams()).extracting(ResolvedStream::type)
				// pit has records=0: the loader checkpointed it without writing a blob
				.containsExactly(StreamType.POSITION, StreamType.CAR_DATA);
		assertThat(manifest.streams().get(1).files()).containsExactly(
				PATH + "/car_data/part-000.jsonl.gz",
				PATH + "/car_data/part-001.jsonl.gz");
	}

	@Test
	void anchorsTheTimelineToThePlannedSessionStart() {
		stubManifest(manifest("\"2023-05-28T13:00:00Z\"", "\"2023-05-28T12:01:04.961Z\""));

		assertThat(reader.readForSession(SESSION_KEY).sessionStart())
				.isEqualTo(Instant.parse("2023-05-28T13:00:00Z"));
	}

	@Test
	void fallsBackToTheFirstIngestedEventWhenTheSessionStartIsMissing() {
		stubManifest(manifest("null", "\"2023-05-28T12:01:04.961Z\""));

		assertThat(reader.readForSession(SESSION_KEY).sessionStart())
				.isEqualTo(Instant.parse("2023-05-28T12:01:04.961Z"));
	}

	@Test
	void rejectsAManifestWithNoUsableAnchor() {
		// Neither anchor is known: failing here beats an NPE surfacing later in the merge comparator.
		stubManifest(manifest("null", "null"));

		assertThatThrownBy(() -> reader.readForSession(SESSION_KEY))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("cannot anchor the replay timeline");
	}

	@Test
	void rejectsAnUnsetSessionKey() {
		assertThatThrownBy(() -> reader.readForSession(0))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("replay.session-key");
	}

	private void stubManifest(String json) {
		when(blobStore.getObject(BUCKET, PATH + "/_manifest.json"))
				.thenReturn(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
	}

	private String manifest(String dateStart, String firstEvent) {
		return """
				{
				  "manifestVersion": 1,
				  "session": { "sessionKey": 9094, "meetingKey": 1210, "year": 2023,
				    "country": "Monaco", "circuit": "Monte Carlo", "meetingName": "Monaco Grand Prix",
				    "sessionName": "Race", "sessionType": "Race",
				    "dateStart": %s, "dateEnd": "2023-05-28T15:00:00Z" },
				  "ingest": { "source": "api.openf1.org/v1", "fetchedAt": "2026-06-15T17:44:55Z", "complete": true },
				  "timeRange": { "first": %s, "last": "2023-05-28T14:57:10.585Z" },
				  "streams": [
				    { "name": "position", "type": "POSITION", "partitionKey": "driver_number",
				      "timestampField": "date", "role": "TIMESERIES",
				      "records": 300, "sizeBytes": 5753, "file": "position.jsonl.gz", "chunks": null },
				    { "name": "pit", "type": "PIT", "partitionKey": "driver_number",
				      "timestampField": "date", "role": "TIMESERIES",
				      "records": 0, "sizeBytes": 0, "file": "pit.jsonl.gz", "chunks": null },
				    { "name": "car_data", "type": "CAR_DATA", "partitionKey": "driver_number",
				      "timestampField": "date", "role": "TIMESERIES",
				      "records": 531120, "sizeBytes": 2630567, "file": null,
				      "chunks": [
				        { "file": "car_data/part-000.jsonl.gz", "records": 45540, "sizeBytes": 519151,
				          "from": "2023-05-28T13:00:00Z", "to": "2023-05-28T13:10:00Z" },
				        { "file": "car_data/part-001.jsonl.gz", "records": 45540, "sizeBytes": 519151,
				          "from": "2023-05-28T13:10:00Z", "to": "2023-05-28T13:20:00Z" }
				      ] }
				  ]
				}
				""".formatted(dateStart, firstEvent);
	}

	private SessionIndex.Entry entry() {
		return new SessionIndex.Entry(SESSION_KEY, 1210, 2023, "Monaco", "Monte Carlo",
				"Monaco Grand Prix", "Race", "Race",
				"2023-05-28T13:00:00Z", "2023-05-28T15:00:00Z", PATH, true);
	}
}

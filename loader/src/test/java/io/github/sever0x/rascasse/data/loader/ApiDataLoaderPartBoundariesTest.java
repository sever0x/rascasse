package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Meeting;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry.Chunk;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import tools.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.time.Clock;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pins the chunked-stream paging of {@code ApiDataLoader}: the session timeline is cut into
 * {@code part-duration-minutes} parts, each part is fetched in {@code window-duration-minutes}
 * sub-windows, and both series tile the session end to end.
 *
 * <p>A gap or an overlap here is silent - the archive still looks complete and only the missing
 * seconds on the dashboard give it away - so the tiling is asserted rather than the record counts.
 *
 * <p>The session runs 25 minutes with 10-minute parts and 3-minute windows, so neither the part
 * grid nor the window grid divides the session evenly and both clamps are exercised.
 */
class ApiDataLoaderPartBoundariesTest {

	private static final String BUCKET = "test-bucket";

	private static final int PART_MINUTES = 10;

	private static final int WINDOW_MINUTES = 3;

	private static final long SESSION_KEY = 9094L;

	private static final long MEETING_KEY = 1210L;

	private static final OffsetDateTime SESSION_START = OffsetDateTime.parse("2023-05-28T13:00:00+00:00");

	private static final OffsetDateTime SESSION_END = SESSION_START.plusMinutes(25);

	private static final String SESSION_PREFIX = "year=2023/meeting=1210_monaco_grand_prix/session=9094_race";

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();

	private final ApiRetriever apiRetriever = mock(ApiRetriever.class);

	@BeforeEach
	void ingestOneSession() {
		Meeting meeting = new Meeting(MEETING_KEY, "Monaco Grand Prix", "Grand Prix de Monaco", "Monte Carlo",
				114, "MON", "Monaco", null, 22, "Monte Carlo", "street", null, null,
				"02:00:00", SESSION_START.toString(), SESSION_END.toString(), 2023, false);
		Session session = new Session(SESSION_KEY, "Race", "Race", SESSION_START, SESSION_END, MEETING_KEY,
				22L, "Monte Carlo", 114L, "MON", "Monaco", "Monte Carlo", "02:00:00", 2023, false);

		when(apiRetriever.getMeetings(2023)).thenReturn(List.of(meeting));
		when(apiRetriever.getSessionsByMeeting(2023, MEETING_KEY)).thenReturn(List.of(session));

		IngestionProperties properties = new IngestionProperties();
		properties.setBucket(BUCKET);
		properties.setYear(2023);
		properties.setMeetingKeys(List.of(MEETING_KEY));
		properties.setPartDurationMinutes(PART_MINUTES);
		properties.setWindowDurationMinutes(WINDOW_MINUTES);

		new ApiDataLoader(apiRetriever, blobStore, new TelemetrySerializer(objectMapper), storageKeyBuilder,
				objectMapper, properties, new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper), Clock.systemUTC())
				.load();
	}

	@Test
	void windowsTileTheSessionWithNoGapAndNoOverlap() {
		List<Window> windows = carDataWindows();

		assertThat(windows).isNotEmpty();
		assertThat(windows.getFirst().from()).isEqualTo(SESSION_START);
		assertThat(windows.getLast().to()).isEqualTo(SESSION_END);
		for (int i = 1; i < windows.size(); i++) {
			assertThat(windows.get(i).from())
					.as("window %d starts where window %d ended", i, i - 1)
					.isEqualTo(windows.get(i - 1).to());
		}
	}

	@Test
	void noWindowIsLongerThanTheConfiguredWindow() {
		for (Window window : carDataWindows()) {
			assertThat(Duration.between(window.from(), window.to()))
					.as("window %s..%s", window.from(), window.to())
					.isPositive()
					.isLessThanOrEqualTo(Duration.ofMinutes(WINDOW_MINUTES));
		}
	}

	@Test
	void partBoundariesFollowPartDurationMinutes() {
		List<Chunk> chunks = chunksOf(StreamType.CAR_DATA);

		assertThat(chunks).hasSize(3);
		assertThat(chunks).extracting(Chunk::file)
				.containsExactly("car_data/part-000.jsonl.gz", "car_data/part-001.jsonl.gz", "car_data/part-002.jsonl.gz");
		assertThat(chunks).extracting(c -> OffsetDateTime.parse(c.from()))
				.containsExactly(SESSION_START, SESSION_START.plusMinutes(10), SESSION_START.plusMinutes(20));
		// The tail part is short: it stops at the session end instead of running 10 minutes past it.
		assertThat(chunks).extracting(c -> OffsetDateTime.parse(c.to()))
				.containsExactly(SESSION_START.plusMinutes(10), SESSION_START.plusMinutes(20), SESSION_END);
	}

	@Test
	void partsTileTheSessionWithNoGapAndNoOverlap() {
		List<Chunk> chunks = chunksOf(StreamType.CAR_DATA);

		assertThat(OffsetDateTime.parse(chunks.getFirst().from())).isEqualTo(SESSION_START);
		assertThat(OffsetDateTime.parse(chunks.getLast().to())).isEqualTo(SESSION_END);
		for (int i = 1; i < chunks.size(); i++) {
			assertThat(OffsetDateTime.parse(chunks.get(i).from()))
					.as("part %d starts where part %d ended", i, i - 1)
					.isEqualTo(OffsetDateTime.parse(chunks.get(i - 1).to()));
		}
	}

	@Test
	void everyWindowStaysInsideOnePart() {
		List<Chunk> chunks = chunksOf(StreamType.CAR_DATA);

		for (Window window : carDataWindows()) {
			long enclosing = chunks.stream()
					.filter(c -> !window.from().isBefore(OffsetDateTime.parse(c.from()))
							&& !window.to().isAfter(OffsetDateTime.parse(c.to())))
					.count();
			assertThat(enclosing)
					.as("window %s..%s falls inside exactly one part", window.from(), window.to())
					.isEqualTo(1);
		}
	}

	@Test
	void everyPartIsStoredAtTheKeyTheManifestNames() {
		for (Chunk chunk : chunksOf(StreamType.CAR_DATA)) {
			assertThat(blobStore.exists(BUCKET, SESSION_PREFIX + "/" + chunk.file()))
					.as("blob for %s", chunk.file())
					.isTrue();
		}
	}

	/** Both chunked streams are paged by the same code, so location must carry the same part grid. */
	@Test
	void locationUsesTheSamePartGridAsCarData() {
		assertThat(boundsOf(chunksOf(StreamType.LOCATION)))
				.isEqualTo(boundsOf(chunksOf(StreamType.CAR_DATA)));
	}

	private static List<String> boundsOf(List<Chunk> chunks) {
		return chunks.stream().map(c -> c.from() + ".." + c.to()).toList();
	}

	private List<Window> carDataWindows() {
		ArgumentCaptor<OffsetDateTime> from = ArgumentCaptor.forClass(OffsetDateTime.class);
		ArgumentCaptor<OffsetDateTime> to = ArgumentCaptor.forClass(OffsetDateTime.class);
		verify(apiRetriever, atLeastOnce()).fetchWindow(eq(StreamType.CAR_DATA), eq(SESSION_KEY), from.capture(), to.capture());

		List<Window> windows = new ArrayList<>();
		for (int i = 0; i < from.getAllValues().size(); i++) {
			windows.add(new Window(from.getAllValues().get(i), to.getAllValues().get(i)));
		}
		return windows;
	}

	private List<Chunk> chunksOf(StreamType type) {
		SessionManifest manifest;
		try (InputStream in = blobStore.getObject(BUCKET, SESSION_PREFIX + "/_manifest.json")) {
			manifest = objectMapper.readValue(in, SessionManifest.class);
		} catch (Exception e) {
			throw new IllegalStateException("Could not read the manifest the run wrote", e);
		}
		StreamEntry entry = manifest.streams().stream()
				.filter(s -> s.name().equals(type.id()))
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("No %s entry in the manifest".formatted(type.id())));
		assertThat(entry.file()).as("a chunked stream carries chunks, not a single file").isNull();
		return entry.chunks();
	}

	/** One {@code date>=}/{@code date<} slice as the loader asked for it. */
	private record Window(OffsetDateTime from, OffsetDateTime to) {}
}

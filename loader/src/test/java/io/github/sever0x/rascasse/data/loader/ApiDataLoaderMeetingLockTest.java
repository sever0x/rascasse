package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Meeting;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.index.SessionIndex;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pins the meeting {@code .lock}: {@code ApiDataLoader} writes it only when every session of the
 * meeting finished. The lock short-circuits the whole meeting on the next run, so writing it after
 * a failure would hide the missing session for good - no later run would look at that meeting again.
 *
 * <p>One session is made to fail by throwing from its first fetch (drivers), the way a network error
 * reaches the loader.
 */
class ApiDataLoaderMeetingLockTest {

	private static final String BUCKET = "test-bucket";

	private static final long MEETING_KEY = 1210L;

	private static final long GOOD_SESSION = 9094L;

	private static final long BAD_SESSION = 9095L;

	private static final String MEETING_LOCK_KEY = "year=2023/meeting=1210_monaco_grand_prix/.lock";

	private static final OffsetDateTime START = OffsetDateTime.parse("2023-05-28T13:00:00+00:00");

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();

	private final ApiRetriever apiRetriever = mock(ApiRetriever.class);

	private ApiDataLoader loader;

	@BeforeEach
	void wireOneMeetingWithTwoSessions() {
		Meeting meeting = new Meeting(MEETING_KEY, "Monaco Grand Prix", "Grand Prix de Monaco", "Monte Carlo",
				114, "MON", "Monaco", null, 22, "Monte Carlo", "street", null, null,
				"02:00:00", START.toString(), START.plusHours(2).toString(), 2023, false);

		when(apiRetriever.getMeetings(2023)).thenReturn(List.of(meeting));
		when(apiRetriever.getSessionsByMeeting(2023, MEETING_KEY)).thenReturn(List.of(
				session(GOOD_SESSION, "Practice 1"),
				session(BAD_SESSION, "Race")));
		// A race without a result is not finished.
		doReturn(List.of(objectMapper.createObjectNode().put("position", 1)))
				.when(apiRetriever).fetch(StreamType.SESSION_RESULT, BAD_SESSION);

		IngestionProperties properties = new IngestionProperties();
		properties.setBucket(BUCKET);
		properties.setYear(2023);
		properties.setMeetingKeys(List.of(MEETING_KEY));
		properties.setPartDurationMinutes(10);
		properties.setWindowDurationMinutes(2);

		loader = new ApiDataLoader(apiRetriever, blobStore, new TelemetrySerializer(objectMapper), storageKeyBuilder,
				objectMapper, properties, new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper), Clock.systemUTC());
	}

	@Test
	void aFailedSessionLeavesTheMeetingUnlocked() {
		failOn(BAD_SESSION);

		loader.load();

		assertThat(blobStore.exists(BUCKET, MEETING_LOCK_KEY))
				.as("meeting .lock after a failed session")
				.isFalse();
	}

	@Test
	void theOtherSessionsOfAFailedMeetingAreStillArchived() {
		failOn(BAD_SESSION);

		loader.load();

		assertThat(blobStore.exists(BUCKET, "year=2023/meeting=1210_monaco_grand_prix/session=9094_practice_1/_manifest.json"))
				.as("manifest of the session that did finish")
				.isTrue();
		assertThat(blobStore.exists(BUCKET, "year=2023/meeting=1210_monaco_grand_prix/session=9095_race/_manifest.json"))
				.as("manifest of the session that failed on its first fetch")
				.isFalse();
	}

	@Test
	void aRerunAfterAFailureFetchesTheMeetingAgainAndLocksIt() {
		failOn(BAD_SESSION);
		loader.load();

		// Second run, same archive, the endpoint now answers.
		doReturn(List.of()).when(apiRetriever).fetch(StreamType.SESSIONS, BAD_SESSION);
		loader.load();

		verify(apiRetriever, times(2)).getSessionsByMeeting(2023, MEETING_KEY);
		verify(apiRetriever, times(2)).fetch(StreamType.SESSIONS, BAD_SESSION);
		assertThat(blobStore.exists(BUCKET, MEETING_LOCK_KEY))
				.as("meeting .lock after the rerun completed the meeting")
				.isTrue();
	}

	@Test
	void aMeetingWhoseSessionsAllFinishIsLocked() {
		loader.load();

		assertThat(blobStore.exists(BUCKET, MEETING_LOCK_KEY))
				.as("meeting .lock after every session finished")
				.isTrue();
	}

	@Test
	void aLockedMeetingIsNotFetchedAgain() {
		loader.load();
		loader.load();

		verify(apiRetriever, times(1)).getSessionsByMeeting(2023, MEETING_KEY);
	}

	/** A run over listed meetings leaves the rest of the year missing, so the year stays unlocked. */
	@Test
	void aRunOverListedMeetingsNeverLocksTheYear() {
		loader.load();

		assertThat(blobStore.exists(BUCKET, storageKeyBuilder.yearLockKey(2023))).isFalse();
	}

	/** The index is rebuilt from the manifests on disk, so a session that wrote none stays out of it. */
	@Test
	void aFailedSessionDoesNotReachTheSessionIndex() {
		failOn(BAD_SESSION);

		loader.load();

		assertThat(readIndex().sessions())
				.extracting(SessionIndex.Entry::sessionKey)
				.containsExactly(GOOD_SESSION);
	}

	private SessionIndex readIndex() {
		try (InputStream in = blobStore.getObject(BUCKET, storageKeyBuilder.indexKey())) {
			return objectMapper.readValue(in, SessionIndex.class);
		} catch (Exception e) {
			throw new IllegalStateException("Could not read the index the run wrote", e);
		}
	}

	private void failOn(long sessionKey) {
		doThrow(new IllegalStateException("OpenF1 unreachable")).when(apiRetriever).fetch(StreamType.SESSIONS, sessionKey);
	}

	private static Session session(long sessionKey, String name) {
		return new Session(sessionKey, name.startsWith("Race") ? "Race" : "Practice", name,
				START, START.plusMinutes(5), MEETING_KEY, 22L, "Monte Carlo", 114L, "MON",
				"Monaco", "Monte Carlo", "02:00:00", 2023, false);
	}
}

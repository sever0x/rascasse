package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Meeting;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.index.SessionIndex;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Pins which meetings and sessions of a season the loader takes, and when it may close a meeting or a
 * year with a {@code .lock}. Both locks stop every later run, so one written too early loses the
 * sessions still to come without a word.
 */
class ApiDataLoaderSeasonTest {

	private static final String BUCKET = "test-bucket";

	private static final int YEAR = 2026;

	private static final long BAHRAIN = 1308L;

	private static final long SINGAPORE = 1296L;

	private static final String BAHRAIN_LOCK = "year=2026/meeting=1308_bahrain/.lock";

	private static final String YEAR_LOCK = "year=2026/.lock";

	private static final OffsetDateTime FRIDAY = OffsetDateTime.parse("2026-10-02T12:00:00+00:00");

	/** Every session of the fixture is long over at this moment. */
	private static final Instant AFTER_THE_WEEKEND = Instant.parse("2026-10-10T00:00:00Z");

	private final ObjectMapper objectMapper = new ObjectMapper();

	private final InMemoryBlobStore blobStore = new InMemoryBlobStore();

	private final StorageKeyBuilder storageKeyBuilder = new StorageKeyBuilder();

	private final ApiRetriever apiRetriever = mock(ApiRetriever.class);

	private final IngestionProperties properties = new IngestionProperties();

	@BeforeEach
	void setUp() {
		properties.setBucket(BUCKET);
		properties.setYear(YEAR);
		properties.setPartDurationMinutes(10);
		properties.setWindowDurationMinutes(2);
		doReturn(List.of(objectMapper.createObjectNode().put("position", 1)))
				.when(apiRetriever).fetch(eq(StreamType.SESSION_RESULT), anyLong());
	}

	@Test
	void loadsOnlyListedMeetings() {
		meetings(meeting(SINGAPORE, "Singapore"), meeting(BAHRAIN, "Bahrain"), meeting(1297L, "Austin"));
		sessions(BAHRAIN, session(11725L, "Practice 1", FRIDAY));
		properties.setMeetingKeys(List.of(BAHRAIN));

		load(AFTER_THE_WEEKEND);

		verify(apiRetriever).getSessionsByMeeting(YEAR, BAHRAIN);
		verify(apiRetriever, never()).getSessionsByMeeting(YEAR, SINGAPORE);
		verify(apiRetriever, never()).getSessionsByMeeting(YEAR, 1297L);
		assertThat(indexedSessions()).containsExactly(11725L);
		assertThat(exists(YEAR_LOCK)).as("the rest of the year is still missing").isFalse();
	}

	@Test
	void failsOnAMeetingKeyOutsideTheYear() {
		meetings(meeting(BAHRAIN, "Bahrain"));
		properties.setMeetingKeys(List.of(BAHRAIN, 9999L));

		assertThatThrownBy(() -> load(AFTER_THE_WEEKEND))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("9999")
				.hasMessageContaining("2026");
		verify(apiRetriever, never()).getSessionsByMeeting(YEAR, BAHRAIN);
	}

	@Test
	void skipsCancelledMeetingsAndSessionsBeforeAnyStreamRequest() {
		meetings(cancelledMeeting(1282L, "Jeddah"), meeting(BAHRAIN, "Bahrain"));
		sessions(1282L, session(11262L, "Race", FRIDAY));
		sessions(BAHRAIN, cancelled(11257L, "Race", FRIDAY));

		load(AFTER_THE_WEEKEND);

		verify(apiRetriever, never()).getSessionsByMeeting(YEAR, 1282L);
		verify(apiRetriever, never()).fetch(any(), anyLong());
		verify(apiRetriever, never()).fetchWindow(any(), anyLong(), any(), any());
		assertThat(blobStore.list(BUCKET, "year=")).noneMatch(key -> key.contains("session=") || key.contains("1282"));
		assertThat(indexedSessions()).isEmpty();
	}

	@Test
	void skipsTestingDays() {
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11200L, "Day 1", FRIDAY), session(11725L, "Practice 1", FRIDAY));

		load(AFTER_THE_WEEKEND);

		verify(apiRetriever, never()).fetch(any(), eq(11200L));
		assertThat(indexedSessions()).containsExactly(11725L);
	}

	@Test
	void skipsAnUnsettledSessionAndLeavesTheMeetingUnlocked() {
		OffsetDateTime sunday = FRIDAY.plusDays(2);
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11725L, "Practice 1", FRIDAY), session(11731L, "Race", sunday));
		Instant settled = sunday.plusMinutes(5).toInstant().plus(Duration.ofHours(6));

		load(settled.minusSeconds(1));

		verify(apiRetriever, never()).fetch(any(), eq(11731L));
		assertThat(indexedSessions()).containsExactly(11725L);
		assertThat(exists(BAHRAIN_LOCK)).isFalse();
		assertThat(exists(YEAR_LOCK)).isFalse();

		load(settled);

		assertThat(indexedSessions()).containsExactly(11725L, 11731L);
		assertThat(exists(BAHRAIN_LOCK)).isTrue();
	}

	@Test
	void writesTheYearLockOnlyWhenEveryMeetingIsLocked() {
		meetings(meeting(SINGAPORE, "Singapore"), meeting(BAHRAIN, "Bahrain"), cancelledMeeting(1282L, "Jeddah"));
		sessions(SINGAPORE, session(11373L, "Practice 1", FRIDAY));
		sessions(BAHRAIN, session(11725L, "Practice 1", FRIDAY));
		doThrow(new IllegalStateException("OpenF1 unreachable")).when(apiRetriever).fetch(StreamType.DRIVERS, 11725L);

		load(AFTER_THE_WEEKEND);

		assertThat(exists("year=2026/meeting=1296_singapore/.lock")).isTrue();
		assertThat(exists(YEAR_LOCK)).isFalse();

		doReturn(List.of()).when(apiRetriever).fetch(StreamType.DRIVERS, 11725L);
		load(AFTER_THE_WEEKEND);

		assertThat(exists(YEAR_LOCK)).isTrue();

		clearInvocations(apiRetriever);
		load(AFTER_THE_WEEKEND);

		verify(apiRetriever, never()).getMeetings(YEAR);
	}

	/** An archive of another year may carry the old lock at the bucket root. It must not stop this year. */
	@Test
	void neverReadsOrWritesTheBucketRootLock() {
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11725L, "Practice 1", FRIDAY));

		load(AFTER_THE_WEEKEND);
		assertThat(exists(".lock")).isFalse();

		blobStore.putObject(BUCKET, ".lock", new ByteArrayInputStream(new byte[]{1}), 1);
		clearInvocations(apiRetriever);
		properties.setYear(2025);
		load(AFTER_THE_WEEKEND);

		verify(apiRetriever).getMeetings(2025);
	}

	/** OpenF1 answers 404 for a year it has no data for, and for a meeting whose sessions it does not list yet. */
	@Test
	void anEmptyAnswerLocksNothing() {
		load(AFTER_THE_WEEKEND);
		assertThat(exists(YEAR_LOCK)).isFalse();

		meetings(meeting(BAHRAIN, "Bahrain"));
		load(AFTER_THE_WEEKEND);

		assertThat(exists(BAHRAIN_LOCK)).isFalse();
		assertThat(exists(YEAR_LOCK)).isFalse();
	}

	@Test
	void sessionsAreIngestedInDateOrder() {
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11400L, "Race", FRIDAY.plusDays(2)), session(11401L, "Qualifying", FRIDAY.plusDays(1)),
				session(11402L, "Practice 1", FRIDAY));

		load(AFTER_THE_WEEKEND);

		InOrder order = inOrder(apiRetriever);
		order.verify(apiRetriever).fetch(StreamType.DRIVERS, 11402L);
		order.verify(apiRetriever).fetch(StreamType.DRIVERS, 11401L);
		order.verify(apiRetriever).fetch(StreamType.DRIVERS, 11400L);
	}

	@ParameterizedTest
	@ValueSource(strings = {"Race", "Sprint", "Qualifying", "Sprint Qualifying"})
	void sessionWithoutResultStaysIncompleteAndIsRetried(String name) {
		String path = "year=2026/meeting=1308_bahrain/session=11731_" + name.toLowerCase(Locale.ROOT).replace(' ', '_');
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11731L, name, FRIDAY));
		JsonNode standing = objectMapper.createObjectNode().put("position_current", 1);
		doReturn(List.of(standing)).when(apiRetriever).fetch(StreamType.CHAMPIONSHIP_DRIVERS, 11731L);
		doReturn(List.of(standing)).when(apiRetriever).fetch(StreamType.CHAMPIONSHIP_TEAMS, 11731L);
		doReturn(List.of()).when(apiRetriever).fetch(StreamType.SESSION_RESULT, 11731L);

		load(AFTER_THE_WEEKEND);

		SessionManifest manifest = manifest(path);
		assertThat(manifest.ingest().complete()).isFalse();
		assertThat(manifest.streams()).extracting(SessionManifest.StreamEntry::name)
				.contains("drivers", "location").doesNotContain("session_result");
		assertThat(exists(BAHRAIN_LOCK)).isFalse();

		clearInvocations(apiRetriever);
		JsonNode winner = objectMapper.createObjectNode().put("position", 1);
		doReturn(List.of(winner)).when(apiRetriever).fetch(StreamType.SESSION_RESULT, 11731L);
		load(AFTER_THE_WEEKEND);

		verify(apiRetriever).fetch(any(), anyLong());
		verify(apiRetriever, never()).fetchWindow(any(), anyLong(), any(), any());
		assertThat(manifest(path).ingest().complete()).isTrue();
		assertThat(exists(BAHRAIN_LOCK)).isTrue();
	}

	/** The standings follow from the result, so an empty answer before it must not be kept as the last word. */
	@Test
	void standingsThatCameEmptyBeforeTheResultAreRequestedAgain() {
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11731L, "Race", FRIDAY));
		doReturn(List.of()).when(apiRetriever).fetch(StreamType.SESSION_RESULT, 11731L);
		load(AFTER_THE_WEEKEND);

		JsonNode first = objectMapper.createObjectNode().put("position", 1);
		for (StreamType type : List.of(StreamType.SESSION_RESULT, StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_TEAMS)) {
			doReturn(List.of(first)).when(apiRetriever).fetch(type, 11731L);
		}
		load(AFTER_THE_WEEKEND);

		assertThat(manifest("year=2026/meeting=1308_bahrain/session=11731_race").streams())
				.filteredOn(entry -> List.of("championship_drivers", "championship_teams").contains(entry.name()))
				.hasSize(2).allSatisfy(entry -> assertThat(entry.records()).isEqualTo(1));
	}

	@Test
	void aSessionWithNoNameIsSkippedAndOneWithNoEndKeepsTheMeetingUnlocked() {
		Session endless = session(11731L, "Race", FRIDAY);
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11725L, null, FRIDAY), new Session(endless.sessionKey(), endless.sessionType(),
				endless.sessionName(), endless.dateStart(), null, endless.meetingKey(), endless.circuitKey(),
				endless.circuitShortName(), endless.countryKey(), endless.countryCode(), endless.countryName(),
				endless.location(), endless.gmtOffset(), endless.year(), false));

		load(AFTER_THE_WEEKEND);

		verify(apiRetriever, never()).fetch(any(), anyLong());
		assertThat(exists(BAHRAIN_LOCK)).isFalse();
	}

	@Test
	void practiceWithoutResultCompletes() {
		meetings(meeting(BAHRAIN, "Bahrain"));
		sessions(BAHRAIN, session(11725L, "Practice 1", FRIDAY));
		doReturn(List.of()).when(apiRetriever).fetch(StreamType.SESSION_RESULT, 11725L);

		load(AFTER_THE_WEEKEND);

		assertThat(manifest("year=2026/meeting=1308_bahrain/session=11725_practice_1").ingest().complete()).isTrue();
		assertThat(exists(BAHRAIN_LOCK)).isTrue();
	}

	private void load(Instant now) {
		new ApiDataLoader(apiRetriever, blobStore, new TelemetrySerializer(objectMapper), storageKeyBuilder, objectMapper,
				properties, new SessionIndexWriter(blobStore, storageKeyBuilder, objectMapper), Clock.fixed(now, ZoneOffset.UTC))
				.load();
	}

	private boolean exists(String key) {
		return blobStore.exists(BUCKET, key);
	}

	private List<Long> indexedSessions() {
		return objectMapper.readValue(blobStore.getObject(BUCKET, storageKeyBuilder.indexKey()), SessionIndex.class)
				.sessions().stream().map(SessionIndex.Entry::sessionKey).toList();
	}

	private SessionManifest manifest(String sessionPath) {
		return objectMapper.readValue(blobStore.getObject(BUCKET, sessionPath + "/_manifest.json"), SessionManifest.class);
	}

	private void meetings(Meeting... meetings) {
		doReturn(List.of(meetings)).when(apiRetriever).getMeetings(YEAR);
	}

	private void sessions(long meetingKey, Session... sessions) {
		doReturn(List.of(sessions)).when(apiRetriever).getSessionsByMeeting(YEAR, meetingKey);
	}

	private static Meeting meeting(long key, String name) {
		return meeting(key, name, false);
	}

	private static Meeting cancelledMeeting(long key, String name) {
		return meeting(key, name, true);
	}

	private static Meeting meeting(long key, String name, boolean cancelled) {
		return new Meeting(key, name, name, name, 1, "XXX", name, null, 1, name, "permanent", null, null,
				"03:00:00", FRIDAY.toString(), FRIDAY.plusDays(2).toString(), YEAR, cancelled);
	}

	private static Session session(long key, String name, OffsetDateTime start) {
		return session(key, name, start, false);
	}

	private static Session cancelled(long key, String name, OffsetDateTime start) {
		return session(key, name, start, true);
	}

	private static Session session(long key, String name, OffsetDateTime start, boolean cancelled) {
		return new Session(key, name, name, start, start.plusMinutes(5), BAHRAIN, 1L, "Sakhir", 1L, "BRN",
				"Bahrain", "Sakhir", "03:00:00", YEAR, cancelled);
	}
}

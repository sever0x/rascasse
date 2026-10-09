package io.github.sever0x.opentelemetry.serving.store;

import com.redis.testcontainers.RedisContainer;
import io.github.sever0x.opentelemetry.event.BestLap;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.ResultRow;
import io.github.sever0x.opentelemetry.event.ResultStatus;
import io.github.sever0x.opentelemetry.event.SessionPhase;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * The session store on a real Redis: the version rules of the state and the results, the feed's
 * deduplication and cap, and the run marker the three share with the rows.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.bucket=test-bucket"
})
class RedisSessionStoreTest {

	@Container
	@ServiceConnection
	static RedisContainer redis = new RedisContainer(DockerImageName.parse("redis:7.4-alpine"));

	private static final Instant RUN_A = Instant.parse("2026-09-30T09:00:00Z");

	private static final Instant RUN_B = Instant.parse("2026-09-30T10:00:00Z");

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:03:04Z");

	private static final AtomicLong SESSION_SEQUENCE = new AtomicLong(700_000);

	@Autowired
	SessionStore sessionStore;

	@Autowired
	LeaderboardStore leaderboardStore;

	@Autowired
	StringRedisTemplate redisTemplate;

	private static long nextSession() {
		return SESSION_SEQUENCE.incrementAndGet();
	}

	private static SessionState state(long sessionKey, Instant runId, long version, TrackFlag flag) {
		return new SessionState(sessionKey, runId, version, EVENT_TIME, SessionPhase.STARTED,
				null, null, null, null, flag, List.of(), null, null,
				new BestLap(44, 33, "1:15.650"), List.of(), Map.of(), null);
	}

	private static SessionResults results(long sessionKey, Instant runId, long version, double points) {
		ResultRow winner = new ResultRow(1, 1, 78, "1:48:51.980", null, points, null, null, null,
				ResultStatus.CLASSIFIED);
		return new SessionResults(sessionKey, runId, version, EVENT_TIME, List.of(winner), List.of(), List.of(),
				List.of());
	}

	private static FeedEvent feedEvent(long sessionKey, Instant runId, String id, Instant eventTime) {
		return new FeedEvent(sessionKey, runId, id, eventTime, FeedKind.BLUE_FLAG, 12, List.of(20),
				"WAVED BLUE FLAG FOR CAR 20 (MAG)", "BLUE", null, null, null, null, null);
	}

	private static EnrichedRow row(long sessionKey, Instant runId) {
		return new EnrichedRow(sessionKey, 1, runId, 1, EVENT_TIME, "VER", null, null, null, 1, 0, null,
				null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
	}

	private static LapProgress laps(long sessionKey, int driverNumber, Instant runId, long version, String sector1) {
		return new LapProgress(sessionKey, driverNumber, runId, version, 33, Arrays.asList(sector1, null, null),
				Arrays.asList(sector1 == null ? null : List.of(2049, 2051), null, null));
	}

	@Test
	void higherVersionOfStateIsApplied() {
		long session = nextSession();
		sessionStore.applyState(state(session, RUN_A, 1, TrackFlag.GREEN));

		SessionState newer = state(session, RUN_A, 2, TrackFlag.YELLOW);

		assertThat(sessionStore.applyState(newer)).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.state(session)).contains(newer);
	}

	@Test
	void lowerVersionIsRefused() {
		long session = nextSession();
		SessionState held = state(session, RUN_A, 5, TrackFlag.RED);
		sessionStore.applyState(held);

		assertThat(sessionStore.applyState(state(session, RUN_A, 4, TrackFlag.GREEN))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.state(session)).contains(held);
	}

	@Test
	void equalVersionWithDifferentBodyIsApplied() {
		long session = nextSession();
		sessionStore.applyState(state(session, RUN_A, 3, TrackFlag.GREEN));

		assertThat(sessionStore.applyState(state(session, RUN_A, 3, TrackFlag.GREEN))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyState(state(session, RUN_A, 3, TrackFlag.VSC))).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.state(session)).get().extracting(SessionState::trackFlag).isEqualTo(TrackFlag.VSC);
	}

	@Test
	void stateAndResultsOfASessionNeverWrittenAreEmpty() {
		long session = nextSession();

		assertThat(sessionStore.state(session)).isEmpty();
		assertThat(sessionStore.results(session)).isEmpty();
		assertThat(sessionStore.feedSnapshot(session, 100)).isEmpty();
	}

	@Test
	void resultsFollowVersionRules() {
		long session = nextSession();

		assertThat(sessionStore.applyResults(results(session, RUN_A, 1, 25))).isEqualTo(ApplyResult.NEW_RUN);
		assertThat(sessionStore.applyResults(results(session, RUN_A, 2, 26))).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.applyResults(results(session, RUN_A, 1, 25))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyResults(results(session, RUN_A, 2, 26))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyResults(results(session, RUN_A, 2, 25))).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.results(session)).contains(results(session, RUN_A, 2, 25));
	}

	@Test
	void feedEventIsAppliedOnceEvenOnRepeat() {
		long session = nextSession();
		FeedEvent event = feedEvent(session, RUN_A, "98df25f2628d5117", EVENT_TIME);
		sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "0000000000000001", EVENT_TIME.minusSeconds(1)));

		assertThat(sessionStore.applyFeedEvent(event)).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.applyFeedEvent(event)).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.feedSnapshot(session, 100)).extracting(FeedEvent::id)
				.containsExactly("0000000000000001", "98df25f2628d5117");
	}

	@Test
	void feedSnapshotReturnsTheLatestEventsOldestFirst() {
		long session = nextSession();
		for (int i = 4; i >= 0; i--) {
			sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "e" + i, EVENT_TIME.plusSeconds(i)));
		}

		assertThat(sessionStore.feedSnapshot(session, 3)).extracting(FeedEvent::id).containsExactly("e2", "e3", "e4");
	}

	@Test
	void feedIsCappedAtOneThousandEvents() {
		long session = nextSession();
		for (int i = 0; i < 1001; i++) {
			sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "e" + i, EVENT_TIME.plusMillis(i)));
		}

		assertThat(redisTemplate.opsForZSet().size("lb:" + session + ":feed")).isEqualTo(1000);
		assertThat(sessionStore.feedSnapshot(session, 1)).extracting(FeedEvent::id).containsExactly("e1000");
		assertThat(sessionStore.feedSnapshot(session, 1000)).first().extracting(FeedEvent::id).isEqualTo("e1");
		assertThat(sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "e0", EVENT_TIME)))
				.isEqualTo(ApplyResult.REFUSED);
		assertThat(redisTemplate.opsForZSet().size("lb:" + session + ":feed")).isEqualTo(1000);
	}

	@Test
	void resetClearsAllSevenDataKeysAndRaisesTheMarker() {
		long session = nextSession();
		leaderboardStore.apply(row(session, RUN_A));
		sessionStore.applyState(state(session, RUN_A, 1, TrackFlag.GREEN));
		sessionStore.applyResults(results(session, RUN_A, 1, 25));
		sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "a", EVENT_TIME));
		sessionStore.applyLaps(laps(session, 44, RUN_A, 1, "19.760"));

		leaderboardStore.resetSession(session);

		for (String suffix : List.of("", ":ver", ":state", ":results", ":feed", ":laps", ":laps:ver")) {
			assertThat(redisTemplate.hasKey("lb:" + session + suffix)).as("lb:%d%s", session, suffix).isFalse();
		}
		assertThat(redisTemplate.opsForValue().get("lb:" + session + ":run"))
				.isEqualTo(String.valueOf(RUN_A.toEpochMilli() + 1));
		assertThat(sessionStore.applyState(state(session, RUN_A, 2, TrackFlag.GREEN))).isEqualTo(ApplyResult.REFUSED);
	}

	@Test
	void allEightKeysGetATtlOfAboutADay() {
		long session = nextSession();
		leaderboardStore.apply(row(session, RUN_A));
		sessionStore.applyState(state(session, RUN_A, 1, TrackFlag.GREEN));
		sessionStore.applyResults(results(session, RUN_A, 1, 25));
		sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "a", EVENT_TIME));
		sessionStore.applyLaps(laps(session, 44, RUN_A, 1, "19.760"));

		long aDayInSeconds = Duration.ofHours(24).toSeconds();
		for (String suffix : List.of("", ":ver", ":run", ":state", ":results", ":feed", ":laps", ":laps:ver")) {
			assertThat(redisTemplate.getExpire("lb:" + session + suffix)).as("lb:%d%s", session, suffix)
					.isBetween(aDayInSeconds - 60, aDayInSeconds);
		}
	}

	@Test
	void newRunWipesStateFeedAndResultsAlongWithRows() {
		long session = nextSession();
		leaderboardStore.apply(row(session, RUN_A));
		sessionStore.applyState(state(session, RUN_A, 7, TrackFlag.GREEN));
		sessionStore.applyResults(results(session, RUN_A, 1, 25));
		sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "a", EVENT_TIME));

		assertThat(leaderboardStore.apply(row(session, RUN_B))).isEqualTo(ApplyResult.NEW_RUN);

		assertThat(sessionStore.state(session)).isEmpty();
		assertThat(sessionStore.results(session)).isEmpty();
		assertThat(sessionStore.feedSnapshot(session, 100)).isEmpty();

		assertThat(sessionStore.applyState(state(session, RUN_A, 8, TrackFlag.RED))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyResults(results(session, RUN_A, 2, 25))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "b", EVENT_TIME))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.state(session)).isEmpty();
		assertThat(sessionStore.results(session)).isEmpty();
		assertThat(sessionStore.feedSnapshot(session, 100)).isEmpty();

		assertThat(sessionStore.applyState(state(session, RUN_B, 1, TrackFlag.GREEN))).isEqualTo(ApplyResult.APPLIED);
	}

	@Test
	void stateOfANewRunIsNewRunAndWipesTheRowsOfTheOldOne() {
		long session = nextSession();
		leaderboardStore.apply(row(session, RUN_A));

		assertThat(sessionStore.applyState(state(session, RUN_B, 1, TrackFlag.GREEN))).isEqualTo(ApplyResult.NEW_RUN);
		assertThat(leaderboardStore.snapshot(session)).isEmpty();
	}

	@Test
	void firstFeedEventOfANewRunWipesTheRowsOfTheOldOne() {
		long session = nextSession();
		leaderboardStore.apply(row(session, RUN_A));
		sessionStore.applyResults(results(session, RUN_A, 1, 25));

		assertThat(sessionStore.applyFeedEvent(feedEvent(session, RUN_B, "a", EVENT_TIME))).isEqualTo(ApplyResult.NEW_RUN);

		assertThat(leaderboardStore.snapshot(session)).isEmpty();
		assertThat(sessionStore.results(session)).isEmpty();
		assertThat(sessionStore.feedSnapshot(session, 100)).extracting(FeedEvent::id).containsExactly("a");
	}

	@Test
	void resultsAndFeedOfTheResetRunAreRefused() {
		long session = nextSession();
		sessionStore.applyResults(results(session, RUN_A, 1, 25));
		sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "a", EVENT_TIME));

		leaderboardStore.resetSession(session);

		assertThat(sessionStore.applyResults(results(session, RUN_A, 2, 25))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "b", EVENT_TIME))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.results(session)).isEmpty();
		assertThat(sessionStore.feedSnapshot(session, 100)).isEmpty();
	}

	@Test
	void lapsKeyFollowsTheSameMarker() {
		long session = nextSession();
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_A, 1, null))).isEqualTo(ApplyResult.NEW_RUN);
		assertThat(sessionStore.applyLaps(laps(session, 1, RUN_A, 1, null))).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_A, 2, "19.760"))).isEqualTo(ApplyResult.APPLIED);
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_A, 1, null))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_A, 2, "19.760"))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.laps(session)).extracting(LapProgress::driverNumber, LapProgress::version)
				.containsExactlyInAnyOrder(tuple(44, 2L), tuple(1, 1L));

		// A row of a newer run wipes the laps with everything else the older run left.
		assertThat(leaderboardStore.apply(row(session, RUN_B))).isEqualTo(ApplyResult.NEW_RUN);
		assertThat(sessionStore.laps(session)).isEmpty();
		assertThat(redisTemplate.hasKey("lb:" + session + ":laps:ver")).isFalse();
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_A, 3, "19.760"))).isEqualTo(ApplyResult.REFUSED);
		assertThat(sessionStore.laps(session)).isEmpty();

		// A reset wipes them too and refuses the run it reset.
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_B, 1, null))).isEqualTo(ApplyResult.APPLIED);
		leaderboardStore.resetSession(session);
		assertThat(sessionStore.laps(session)).isEmpty();
		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_B, 2, "19.760"))).isEqualTo(ApplyResult.REFUSED);
	}

	@Test
	void firstLapsOfANewRunWipeTheRowsAndStateOfTheOldOne() {
		long session = nextSession();
		leaderboardStore.apply(row(session, RUN_A));
		sessionStore.applyState(state(session, RUN_A, 1, TrackFlag.GREEN));

		assertThat(sessionStore.applyLaps(laps(session, 44, RUN_B, 1, null))).isEqualTo(ApplyResult.NEW_RUN);

		assertThat(leaderboardStore.snapshot(session)).isEmpty();
		assertThat(sessionStore.state(session)).isEmpty();
		assertThat(sessionStore.laps(session)).singleElement().extracting(LapProgress::runId).isEqualTo(RUN_B);
	}

	@Test
	void runIsTheMarkerOfTheSession() {
		long session = nextSession();
		assertThat(sessionStore.run(session)).isEmpty();

		sessionStore.applyFeedEvent(feedEvent(session, RUN_A, "a", EVENT_TIME));
		assertThat(sessionStore.run(session)).contains(RUN_A);

		leaderboardStore.resetSession(session);
		assertThat(sessionStore.run(session)).contains(RUN_A.plusMillis(1));
	}
}

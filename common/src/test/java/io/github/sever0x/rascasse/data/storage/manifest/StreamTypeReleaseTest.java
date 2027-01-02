package io.github.sever0x.rascasse.data.storage.manifest;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType.Release;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** When replay sends each stream: before the timeline, on it, or only after it ran out. */
class StreamTypeReleaseTest {

	private static final Set<StreamType> AFTER_TIMELINE = EnumSet.of(
			StreamType.SESSION_RESULT, StreamType.STARTING_GRID,
			StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_TEAMS);

	private static final Set<StreamType> BEFORE_TIMELINE = EnumSet.of(
			StreamType.SESSIONS, StreamType.DRIVERS, StreamType.CHAMPIONSHIP_DRIVERS_BEFORE, StreamType.CHAMPIONSHIP_TEAMS_BEFORE);

	@Test
	void driversIsBeforeTimeline() {
		assertThat(StreamType.DRIVERS.release()).isEqualTo(Release.BEFORE_TIMELINE);
	}

	/** Replay sends the year and the name of the session ahead of everything they decide. */
	@Test
	void sessionsIsStaticSessionKeyedAndBeforeTimeline() {
		assertThat(StreamType.byId("sessions")).isEqualTo(StreamType.SESSIONS);
		assertThat(StreamType.SESSIONS.role()).isEqualTo(StreamType.Role.STATIC);
		assertThat(StreamType.SESSIONS.release()).isEqualTo(Release.BEFORE_TIMELINE);
		assertThat(StreamType.SESSIONS.partitionKey()).isEqualTo(StreamType.PartKey.SESSION);
	}

	@Test
	void standingsBeforeTheSessionAreStaticSessionKeyedAndBeforeTimeline() {
		assertThat(List.of(StreamType.CHAMPIONSHIP_DRIVERS_BEFORE, StreamType.CHAMPIONSHIP_TEAMS_BEFORE)).allSatisfy(type -> {
			assertThat(type.role()).as(type.id()).isEqualTo(StreamType.Role.STATIC);
			assertThat(type.release()).as(type.id()).isEqualTo(Release.BEFORE_TIMELINE);
			assertThat(type.partitionKey()).as(type.id()).isEqualTo(StreamType.PartKey.SESSION);
		});
	}

	@Test
	void resultStreamsAreAfterTimeline() {
		assertThat(AFTER_TIMELINE)
				.extracting(StreamType::id)
				.containsExactlyInAnyOrder("session_result", "starting_grid",
						"championship_drivers", "championship_teams");
		assertThat(AFTER_TIMELINE).allSatisfy(type ->
				assertThat(type.release()).as(type.id()).isEqualTo(Release.AFTER_TIMELINE));
	}

	@Test
	void everyOtherStreamIsTimeline() {
		assertThat(StreamType.values()).hasSize(19);

		Arrays.stream(StreamType.values())
				.filter(type -> !BEFORE_TIMELINE.contains(type) && !AFTER_TIMELINE.contains(type))
				.forEach(type -> {
					assertThat(type.role()).as(type.id()).isNotEqualTo(StreamType.Role.STATIC);
					assertThat(type.release()).as(type.id()).isEqualTo(Release.TIMELINE);
				});
	}
}

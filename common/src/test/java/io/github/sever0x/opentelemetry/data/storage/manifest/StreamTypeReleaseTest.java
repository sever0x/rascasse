package io.github.sever0x.opentelemetry.data.storage.manifest;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType.Release;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** When replay sends each stream: before the timeline, on it, or only after it ran out. */
class StreamTypeReleaseTest {

	private static final Set<StreamType> AFTER_TIMELINE = EnumSet.of(
			StreamType.SESSION_RESULT, StreamType.STARTING_GRID,
			StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_TEAMS);

	@Test
	void driversIsBeforeTimeline() {
		assertThat(StreamType.DRIVERS.release()).isEqualTo(Release.BEFORE_TIMELINE);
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
		assertThat(StreamType.values()).hasSize(16);

		Arrays.stream(StreamType.values())
				.filter(type -> type != StreamType.DRIVERS && !AFTER_TIMELINE.contains(type))
				.forEach(type -> {
					assertThat(type.role()).as(type.id()).isNotEqualTo(StreamType.Role.STATIC);
					assertThat(type.release()).as(type.id()).isEqualTo(Release.TIMELINE);
				});
	}
}

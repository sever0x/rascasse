package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.TrackFlag;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.feedEvent;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.results;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.state;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The field names of every stream frame, which the browser's hook reads literally: a renamed field
 * is a frame the dashboard silently ignores.
 */
class StreamFrameJsonTest {

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void snapshotCarriesAllFourParts() {
		JsonNode json = write(new SnapshotFrame(0, RUN, BroadcastStatus.LIVE, List.of(),
				state(SESSION, RUN, 1, TrackFlag.GREEN),
				List.of(feedEvent(SESSION, RUN, "a", RUN)), results(SESSION, RUN, 1)));

		assertThat(names(json)).containsExactly("seq", "runId", "status", "rows", "session", "feed", "results");
		assertThat(json.get("runId").asString()).isEqualTo("2023-05-28T13:00:00Z");
		assertThat(json.get("status").asString()).isEqualTo("live");
	}

	@Test
	void sessionFeedResultsAndStatusFrames() {
		assertThat(names(write(new SessionFrame(3, state(SESSION, RUN, 1, TrackFlag.GREEN)))))
				.containsExactly("seq", "state");
		assertThat(names(write(new FeedFrame(4, RUN, List.of(feedEvent(SESSION, RUN, "a", RUN))))))
				.containsExactly("seq", "runId", "events");
		assertThat(names(write(new ResultsFrame(5, results(SESSION, RUN, 1)))))
				.containsExactly("seq", "results");

		JsonNode status = write(new StatusFrame(6, BroadcastStatus.LIVE, Instant.parse("2023-05-28T14:57:10.585Z"), 25));
		assertThat(names(status)).containsExactly("seq", "status", "playhead", "speed");
		assertThat(status.get("playhead").asString()).isEqualTo("2023-05-28T14:57:10.585Z");
		assertThat(status.get("speed").asInt()).isEqualTo(25);
	}

	private JsonNode write(Object frame) {
		return mapper.readTree(mapper.writeValueAsString(frame));
	}

	private static List<String> names(JsonNode json) {
		return json.propertyNames().stream().toList();
	}
}

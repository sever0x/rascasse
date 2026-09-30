package io.github.sever0x.opentelemetry.serving.replay;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The body replay really sends, parsed the way serving really parses it. Worth a test of its own
 * because the failure is invisible: a phase serving cannot read makes the call throw, the launcher
 * reports the replay as unreachable, and the dashboard says "replay unavailable" while replay is up
 * and broadcasting.
 */
class BroadcastStateParsingTest {

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void readsThePhaseReplaySends() {
		String body = """
				{"phase":"running","runId":"2026-09-06T09:00:00Z","finishedAt":null,"running":true}""";

		BroadcastState state = mapper.readValue(body, BroadcastState.class);

		assertThat(state.phase()).isEqualTo(BroadcastPhase.RUNNING);
		assertThat(state.runId()).isEqualTo(Instant.parse("2026-09-06T09:00:00Z"));
	}

	@Test
	void readsASessionNobodyHasBroadcast() {
		String body = """
				{"phase":"idle","runId":null,"finishedAt":null,"running":false}""";

		assertThat(mapper.readValue(body, BroadcastState.class).phase()).isEqualTo(BroadcastPhase.IDLE);
	}

	/** The phase replay leaves behind when an operator frees the lock of a run that would not stop. */
	@Test
	void readsARunWhoseLockWasReleasedByHand() {
		String body = """
				{"phase":"released","runId":"2026-09-06T09:00:00Z","finishedAt":"2026-09-06T09:05:00Z","running":false}""";

		assertThat(mapper.readValue(body, BroadcastState.class).phase()).isEqualTo(BroadcastPhase.RELEASED);
	}

	@Test
	void playheadAndSpeedAreParsedFromReplaysResponse() {
		String body = """
				{"phase":"running","runId":"2026-09-06T09:00:00Z","finishedAt":null,
				 "playhead":"2023-05-28T13:03:04.123Z","speed":25,"telemetry":true,"running":true}""";

		BroadcastState state = mapper.readValue(body, BroadcastState.class);

		assertThat(state.playhead()).isEqualTo(Instant.parse("2023-05-28T13:03:04.123Z"));
		assertThat(state.speed()).isEqualTo(25);
		assertThat(state.telemetry()).isTrue();
	}

	/** Before its first timeline record a run has no playhead; replay sends an explicit null. */
	@Test
	void aRunWithNoRecordSentYetHasNoPlayhead() {
		String body = """
				{"phase":"running","runId":"2026-09-06T09:00:00Z","finishedAt":null,
				 "playhead":null,"speed":1,"telemetry":false,"running":true}""";

		BroadcastState state = mapper.readValue(body, BroadcastState.class);

		assertThat(state.playhead()).isNull();
		assertThat(state.speed()).isEqualTo(1);
	}

	/** A phase this build does not know must not read as idle, which would start a broadcast. */
	@Test
	void refusesAPhaseItDoesNotKnow() {
		String body = """
				{"phase":"rewinding","runId":null,"finishedAt":null,"running":false}""";

		assertThatThrownBy(() -> mapper.readValue(body, BroadcastState.class))
				.hasMessageContaining("rewinding");
	}
}

package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.time.Instant;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static org.assertj.core.api.Assertions.assertThat;

/** The tick reports replay's phase when it changes, and never asks replay to start anything. */
class StatusTickTest extends AbstractStreamTest {

	@Test
	void statusFrameOnlyOnChange() {
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();
		transport.clear();

		clock.advance(Duration.ofSeconds(1));
		launcher.reports(BroadcastPhase.FINISHED);
		stream.tick();

		assertThat(transport.statuses(emitter)).hasSize(1);
		assertThat(transport.statuses(emitter).get(0).status()).isEqualTo(BroadcastStatus.FINISHED);

		transport.clear();
		clock.advance(Duration.ofSeconds(1));
		stream.tick();

		assertThat(transport.statuses(emitter)).isEmpty();
	}

	@Test
	void idleIsSentAsStopped() {
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();
		transport.clear();

		clock.advance(Duration.ofSeconds(1));
		launcher.reports(BroadcastPhase.IDLE);
		stream.tick();

		assertThat(transport.statuses(emitter)).hasSize(1);
		assertThat(transport.statuses(emitter).get(0).status()).isEqualTo(BroadcastStatus.STOPPED);
	}

	@Test
	void anUnreachableReplayIsSentAsUnavailable() {
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();
		transport.clear();

		clock.advance(Duration.ofSeconds(1));
		launcher.unreachable();
		stream.tick();

		assertThat(transport.statuses(emitter)).hasSize(1);
		assertThat(transport.statuses(emitter).get(0).status()).isEqualTo(BroadcastStatus.UNAVAILABLE);
	}

	@Test
	void tickNeverStartsABroadcast() {
		stream.subscribe(SESSION);
		launcher.reports(BroadcastPhase.IDLE);

		for (int i = 0; i < 5; i++) {
			clock.advance(Duration.ofSeconds(1));
			stream.tick();
		}

		assertThat(launcher.startAttempts).hasValue(0);
	}

	@Test
	void statusFrameIsSentWhenOnlyPlayheadMoved() {
		launcher.reports(BroadcastPhase.RUNNING, Instant.parse("2023-05-28T13:03:04Z"));
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();
		transport.clear();

		clock.advance(Duration.ofSeconds(1));
		launcher.reports(BroadcastPhase.RUNNING, Instant.parse("2023-05-28T13:03:29Z"));
		stream.tick();

		assertThat(transport.statuses(emitter)).singleElement().satisfies(status -> {
			assertThat(status.status()).isEqualTo(BroadcastStatus.LIVE);
			assertThat(status.playhead()).isEqualTo(Instant.parse("2023-05-28T13:03:29Z"));
			assertThat(status.speed()).isEqualTo(25);
			assertThat(status.telemetry()).isFalse();
		});
	}

	@Test
	void statusFrameSaysWhetherTheRunPutsTelemetryOnAir() {
		launcher.reportsWithTelemetry(BroadcastPhase.RUNNING, Instant.parse("2023-05-28T13:03:04Z"));
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();
		transport.clear();

		clock.advance(Duration.ofSeconds(1));
		launcher.reportsWithTelemetry(BroadcastPhase.RUNNING, Instant.parse("2023-05-28T13:03:29Z"));
		stream.tick();

		assertThat(transport.statuses(emitter)).singleElement()
				.satisfies(status -> assertThat(status.telemetry()).isTrue());
	}

	@Test
	void unreachableReplayLeavesTelemetryUnknown() {
		launcher.unreachable();
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();

		assertThat(transport.statuses(emitter)).allSatisfy(status -> assertThat(status.telemetry()).isNull());
	}

	@Test
	void noStatusFrameWhenNeitherChanged() {
		launcher.reports(BroadcastPhase.RUNNING, Instant.parse("2023-05-28T13:03:04Z"));
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.tick();
		transport.clear();

		for (int i = 0; i < 3; i++) {
			clock.advance(Duration.ofSeconds(1));
			stream.tick();
		}

		assertThat(transport.statuses(emitter)).isEmpty();
	}

	@Test
	void statusIsCheckedOncePerStatusInterval() {
		stream.subscribe(SESSION);
		stream.tick();
		int afterFirstTick = launcher.stateReads.get();

		stream.tick();
		clock.advance(Duration.ofMillis(250));
		stream.tick();

		assertThat(launcher.stateReads).hasValue(afterFirstTick);

		clock.advance(Duration.ofSeconds(1));
		stream.tick();

		assertThat(launcher.stateReads.get()).isEqualTo(afterFirstTick + 1);
	}
}

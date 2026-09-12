package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.List;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.LATER_RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every frame of one connection carries the next number, and a change of run arrives as a whole
 * table rather than as a delta the client would merge into the previous run's rows.
 */
class SeqContinuityTest extends AbstractStreamTest {

	@Test
	void seqGrowsByOneEveryFrame() {
		SseEmitter emitter = stream.subscribe(SESSION);

		stream.onApplied(row(SESSION, 1, RUN, 1, 1));
		stream.tick();

		clock.advance(Duration.ofSeconds(1));
		launcher.reports(BroadcastPhase.FINISHED);
		stream.tick();

		List<Long> seqs = transport.of(emitter).stream()
				.map(StreamTestSupport.Frame::payload)
				.filter(payload -> payload != null)
				.map(payload -> switch (payload) {
					case SnapshotFrame snapshot -> snapshot.seq();
					case DeltaFrame delta -> delta.seq();
					case StatusFrame status -> status.seq();
					default -> -1L;
				})
				.toList();

		assertThat(seqs).containsExactly(0L, 1L, 2L);
	}

	@Test
	void newRunSendsASnapshotNotADelta() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		store.holds(SESSION, row(SESSION, 1, LATER_RUN, 1, 1));
		stream.onNewRun(SESSION);

		assertThat(transport.deltas(emitter)).isEmpty();
		assertThat(transport.snapshots(emitter)).hasSize(1);
		SnapshotFrame snapshot = transport.snapshots(emitter).get(0);
		assertThat(snapshot.runId()).isEqualTo(LATER_RUN);
		assertThat(snapshot.rows()).hasSize(1);
	}

	@Test
	void newRunDropsTheRowsOfTheRunBeforeIt() {
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.onApplied(row(SESSION, 1, RUN, 1, 1));

		store.holds(SESSION, row(SESSION, 1, LATER_RUN, 1, 1));
		stream.onNewRun(SESSION);
		transport.clear();
		stream.tick();

		// The buffered row of the old run is gone with the run: nothing is sent after the snapshot.
		assertThat(transport.deltas(emitter)).isEmpty();
	}

	@Test
	void resetSendsAnEmptySnapshotWithStarting() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.onReset(SESSION);

		assertThat(transport.snapshots(emitter)).hasSize(1);
		SnapshotFrame snapshot = transport.snapshots(emitter).get(0);
		assertThat(snapshot.rows()).isEmpty();
		assertThat(snapshot.runId()).isNull();
		assertThat(snapshot.status()).isEqualTo(BroadcastStatus.STARTING);
	}
}

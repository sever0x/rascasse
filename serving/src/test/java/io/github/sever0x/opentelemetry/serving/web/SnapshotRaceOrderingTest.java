package io.github.sever0x.opentelemetry.serving.web;

import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.LATER_RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What happens to a row that lands while a new viewer is still reading the store. The subscriber is
 * registered before that read, so the row can be duplicated but never lost, and a run change during
 * the window wins over the read it makes stale.
 *
 * <p>The window is opened by the hook, not by a sleep: the test does its work inside
 * {@code beforeRead} or {@code afterRead}, so the interleaving is the same on every run.
 */
class SnapshotRaceOrderingTest extends AbstractStreamTest {

	@Test
	void rowAppliedBetweenSubscribeAndReadIsNotLost() {
		hook.before = () -> {
			stream.onApplied(row(SESSION, 1, RUN, 1, 1));
			store.holds(SESSION, row(SESSION, 1, RUN, 1, 1));
		};

		SseEmitter emitter = stream.subscribe(SESSION);

		// The row was in the store by the time it was read, so the snapshot carries it. The copy left
		// in the buffer goes out on the next tick: a duplicate the client absorbs, not a gap.
		assertThat(transport.snapshots(emitter).get(0).rows()).hasSize(1);
		stream.tick();
		assertThat(transport.deltas(emitter).get(0).rows().get(0).driverNumber()).isEqualTo(1);
	}

	@Test
	void rowDrainedByATickBeforeTheSnapshotArrivesInTheFirstDelta() {
		hook.after = () -> {
			stream.onApplied(row(SESSION, 1, RUN, 1, 1));
			stream.tick();
		};

		SseEmitter emitter = stream.subscribe(SESSION);

		List<Object> payloads = transport.of(emitter).stream()
				.map(StreamTestSupport.Frame::payload)
				.filter(payload -> payload != null)
				.toList();

		// The tick found this subscriber not ready, so it put the row in its backlog instead of
		// sending a delta ahead of the snapshot. The snapshot comes first, the row right after it.
		assertThat(payloads.get(0)).isInstanceOf(SnapshotFrame.class);
		assertThat(payloads.get(1)).isInstanceOf(DeltaFrame.class);
		assertThat(((DeltaFrame) payloads.get(1)).rows().get(0).driverNumber()).isEqualTo(1);
	}

	@Test
	void newRunBetweenReadAndSendWinsOverTheStaleRead() {
		store.holds(SESSION, row(SESSION, 1, RUN, 4, 7));
		hook.after = () -> {
			store.holds(SESSION, row(SESSION, 1, LATER_RUN, 1, 1));
			stream.onNewRun(SESSION);
		};

		SseEmitter emitter = stream.subscribe(SESSION);

		// The read that subscribe holds belongs to the run that has just been replaced, so it is
		// thrown away rather than sent after the newer snapshot.
		assertThat(transport.snapshots(emitter)).hasSize(1);
		SnapshotFrame snapshot = transport.snapshots(emitter).get(0);
		assertThat(snapshot.runId()).isEqualTo(LATER_RUN);
		assertThat(snapshot.rows().get(0).position()).isEqualTo(1);
	}
}

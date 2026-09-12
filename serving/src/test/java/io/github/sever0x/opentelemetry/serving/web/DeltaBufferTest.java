package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.LATER_RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.row;
import static org.assertj.core.api.Assertions.assertThat;

/** One tick sends one delta per session, merged to at most one row per driver. */
class DeltaBufferTest extends AbstractStreamTest {

	@Test
	void manyUpdatesOfOneDriverInOneTickSendOneRow() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.onApplied(row(SESSION, 1, RUN, 1, 5));
		stream.onApplied(row(SESSION, 1, RUN, 2, 4));
		stream.onApplied(row(SESSION, 1, RUN, 3, 3));
		stream.tick();

		assertThat(transport.deltas(emitter)).hasSize(1);
		DeltaFrame delta = transport.deltas(emitter).get(0);
		assertThat(delta.rows()).hasSize(1);
		assertThat(delta.rows().get(0).version()).isEqualTo(3);
		assertThat(delta.rows().get(0).position()).isEqualTo(3);
	}

	@Test
	void oneDeltaFrameCarriesEveryChangedDriver() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.onApplied(row(SESSION, 1, RUN, 1, 1));
		stream.onApplied(row(SESSION, 44, RUN, 1, 2));
		stream.tick();

		assertThat(transport.deltas(emitter)).hasSize(1);
		assertThat(transport.deltas(emitter).get(0).rows())
				.extracting(EnrichedRow::driverNumber)
				.containsExactlyInAnyOrder(1, 44);
	}

	@Test
	void quietTickSendsNoDelta() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.tick();

		assertThat(transport.deltas(emitter)).isEmpty();
	}

	@Test
	void anOlderVersionOfADriverNeverReplacesANewerOne() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.onApplied(row(SESSION, 1, RUN, 7, 2));
		stream.onApplied(row(SESSION, 1, RUN, 6, 9));
		stream.tick();

		assertThat(transport.deltas(emitter).get(0).rows().get(0).version()).isEqualTo(7);
		assertThat(transport.deltas(emitter).get(0).rows().get(0).position()).isEqualTo(2);
	}

	@Test
	void anEqualVersionKeepsTheLaterArrival() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		// The store writes an equal version when the body differs, so the later arrival is the row
		// the read-model now holds.
		stream.onApplied(row(SESSION, 1, RUN, 4, 8));
		stream.onApplied(row(SESSION, 1, RUN, 4, 6));
		stream.tick();

		assertThat(transport.deltas(emitter).get(0).rows().get(0).position()).isEqualTo(6);
	}

	@Test
	void deltaRunIdIsTheNewestRunAmongItsRows() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.onApplied(row(SESSION, 1, RUN, 1, 1));
		stream.onApplied(row(SESSION, 44, LATER_RUN, 1, 2));
		stream.tick();

		assertThat(transport.deltas(emitter).get(0).runId()).isEqualTo(LATER_RUN);
	}
}

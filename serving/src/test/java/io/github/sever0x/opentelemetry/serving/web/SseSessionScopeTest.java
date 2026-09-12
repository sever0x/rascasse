package io.github.sever0x.opentelemetry.serving.web;

import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.OTHER_SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two sessions can be on air at once, and a viewer of one never sees the other's rows - the same
 * driver number exists in both.
 */
class SseSessionScopeTest extends AbstractStreamTest {

	@Test
	void aViewerOfOneSessionNeverSeesAnotherSessionsRows() {
		SseEmitter race = stream.subscribe(SESSION);
		SseEmitter qualifying = stream.subscribe(OTHER_SESSION);
		transport.clear();

		stream.onApplied(row(SESSION, 1, RUN, 1, 1));
		stream.tick();

		assertThat(transport.deltas(race)).hasSize(1);
		assertThat(transport.deltas(race).get(0).rows().get(0).sessionKey()).isEqualTo(SESSION);
		assertThat(transport.deltas(qualifying)).isEmpty();
	}

	@Test
	void aResetOfOneSessionLeavesTheOtherAlone() {
		SseEmitter race = stream.subscribe(SESSION);
		SseEmitter qualifying = stream.subscribe(OTHER_SESSION);
		transport.clear();

		stream.onReset(SESSION);

		assertThat(transport.snapshots(race)).hasSize(1);
		assertThat(transport.snapshots(qualifying)).isEmpty();
	}
}

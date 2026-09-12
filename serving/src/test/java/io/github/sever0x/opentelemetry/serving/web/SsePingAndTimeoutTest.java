package io.github.sever0x.opentelemetry.serving.web;

import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A connection lives as long as this service says, not as long as the servlet container's own async
 * timeout, and a quiet one is kept alive by a comment rather than by luck.
 *
 * <p>Neither test waits: the timeout is read off the emitter, and the ping is driven by moving the
 * clock and calling the tick.
 */
class SsePingAndTimeoutTest extends AbstractStreamTest {

	@Test
	void emitterUsesTheConfiguredTimeoutRatherThanTheContainerDefault() {
		SseEmitter emitter = stream.subscribe(SESSION);

		assertThat(emitter.getTimeout()).isEqualTo(Duration.ofMinutes(30).toMillis());
	}

	@Test
	void aPingGoesOutOnTheFirstTickAndThenOncePerInterval() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.tick();
		assertThat(transport.pings(emitter)).hasSize(1);

		transport.clear();
		clock.advance(Duration.ofSeconds(14));
		stream.tick();
		assertThat(transport.pings(emitter)).isEmpty();

		clock.advance(Duration.ofSeconds(1));
		stream.tick();
		assertThat(transport.pings(emitter)).hasSize(1);
	}
}

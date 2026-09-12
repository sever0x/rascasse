package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Calls {@link LeaderboardStream#tick()} at the configured pace.
 *
 * <p>{@code @Scheduled} does nothing unless {@code @EnableScheduling} is present somewhere in the
 * context - the annotation still compiles and the bean still starts without it, and the method
 * simply never runs, silently. {@code ServingApplication} carries {@code @EnableScheduling} for
 * that reason. The check inside the method, not a conditional bean, is what a test turns off: it
 * sets {@code serving.stream.scheduler-enabled=false} and calls {@link LeaderboardStream#tick()}
 * itself, so nothing else ticks it at the same time.
 */
@Component
class StreamScheduler {

	private final LeaderboardStream stream;
	private final ServingProperties properties;

	StreamScheduler(LeaderboardStream stream, ServingProperties properties) {
		this.stream = stream;
		this.properties = properties;
	}

	@Scheduled(fixedDelayString = "${serving.stream.tick-interval:250ms}")
	void scheduledTick() {
		if (properties.getStream().isSchedulerEnabled()) {
			stream.tick();
		}
	}
}

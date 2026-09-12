package io.github.sever0x.opentelemetry.serving.web;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

/**
 * The stream's two overridable seams: the wall clock it times ticks against, and the hook a test
 * uses to land a race inside {@link LeaderboardStream#subscribe}. Both back off for a bean a test
 * supplies of the same type.
 */
@Configuration(proxyBeanMethods = false)
class StreamConfig {

	@Bean
	@ConditionalOnMissingBean
	Clock clock() {
		return Clock.systemUTC();
	}

	@Bean
	@ConditionalOnMissingBean
	SnapshotRaceHook snapshotRaceHook() {
		return new SnapshotRaceHook() {
		};
	}
}

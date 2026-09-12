package io.github.sever0x.opentelemetry.serving.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import java.time.Duration;

/**
 * Replaces the framework default, which loses records.
 *
 * <p>That default is {@code FixedBackOff(0, 9)}: ten attempts with no delay, then the record is
 * logged and its offset committed. A Redis outage lasting seconds burns all ten in milliseconds,
 * and a dropped row stays wrong until that driver's next record - for a driver holding station,
 * the end of the broadcast.
 *
 * <p>So a store failure retries with a real back off and no limit: an outage blocks the group
 * instead of losing records from it. The limit this carries: a Redis outage stalls the single
 * listener on {@code leaderboard.enriched} entirely, since every session shares it. A record this
 * build cannot deserialize is the opposite case and keeps the default treatment -
 * {@code DeserializationException} is on the handler's fatal list, so it is logged, committed and
 * skipped rather than re-read forever.
 *
 * <p>Unlimited retry does not cost the consumer its partitions: the back off sleeps once per poll
 * cycle, capped at {@link #MAX_INTERVAL}, far below the five-minute default
 * {@code max.poll.interval.ms}. The cost it does carry is that a record failing on every attempt
 * blocks its partition instead of being skipped.
 */
@Configuration(proxyBeanMethods = false)
class KafkaErrorHandlerConfig {

	private static final Logger LOG = LoggerFactory.getLogger(KafkaErrorHandlerConfig.class);

	private static final Duration INITIAL_INTERVAL = Duration.ofSeconds(1);

	private static final Duration MAX_INTERVAL = Duration.ofSeconds(30);

	/** Boot takes a {@code CommonErrorHandler} bean only if there is exactly one; a second disables both. */
	@Bean
	DefaultErrorHandler kafkaErrorHandler() {
		ExponentialBackOff backOff = new ExponentialBackOff();
		backOff.setInitialInterval(INITIAL_INTERVAL.toMillis());
		backOff.setMultiplier(2);
		backOff.setMaxInterval(MAX_INTERVAL.toMillis());
		// Max elapsed time and max attempts keep their defaults of Long.MAX_VALUE, so the execution
		// never returns STOP and a retryable failure never reaches the recoverer that commits it away.
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(backOff);
		errorHandler.setRetryListeners((record, exception, attempt) -> LOG.warn(
				"Retrying {}-{} offset {} after a failure to apply it (attempt {}): {}",
				record.topic(), record.partition(), record.offset(), attempt, String.valueOf(exception)));
		return errorHandler;
	}
}

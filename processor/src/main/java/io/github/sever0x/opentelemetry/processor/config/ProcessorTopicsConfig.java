package io.github.sever0x.opentelemetry.processor.config;

import io.github.sever0x.opentelemetry.event.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the topics {@code processor} owns. {@code allow.auto.create.topics=false} only guards a
 * consumer - the first produce to an undeclared topic still creates it, with the broker's defaults -
 * so every topic is declared here rather than left to that default.
 *
 * <p>The four session topics have one partition, like the session-keyed {@code *.raw} topics: few
 * sessions are on air at once, and one partition keeps the order within a session.
 */
@Configuration
public class ProcessorTopicsConfig {

	private static final int ENRICHED_PARTITIONS = 20;
	private static final int DLT_PARTITIONS = 1;
	private static final int SESSION_PARTITIONS = 1;
	private static final short REPLICATION_FACTOR = 1;

	@Bean
	public NewTopic leaderboardEnrichedTopic() {
		return TopicBuilder.name(Topics.LEADERBOARD_ENRICHED)
				.partitions(ENRICHED_PARTITIONS)
				.replicas(REPLICATION_FACTOR)
				.config("cleanup.policy", "delete")
				.build();
	}

	@Bean
	public NewTopic sessionStateTopic() {
		return sessionTopic(Topics.SESSION_STATE);
	}

	@Bean
	public NewTopic sessionFeedTopic() {
		return sessionTopic(Topics.SESSION_FEED);
	}

	@Bean
	public NewTopic sessionResultsTopic() {
		return sessionTopic(Topics.SESSION_RESULTS);
	}

	@Bean
	public NewTopic sessionLapsTopic() {
		return sessionTopic(Topics.SESSION_LAPS);
	}

	private static NewTopic sessionTopic(String name) {
		return TopicBuilder.name(name)
				.partitions(SESSION_PARTITIONS)
				.replicas(REPLICATION_FACTOR)
				.config("cleanup.policy", "delete")
				.build();
	}

	@Bean
	public NewTopic processorDltTopic() {
		return TopicBuilder.name(Topics.PROCESSOR_DLT)
				.partitions(DLT_PARTITIONS)
				.replicas(REPLICATION_FACTOR)
				.build();
	}
}

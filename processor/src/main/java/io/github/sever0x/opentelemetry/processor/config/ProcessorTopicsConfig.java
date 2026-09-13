package io.github.sever0x.opentelemetry.processor.config;

import io.github.sever0x.opentelemetry.event.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the two topics {@code processor} owns. {@code allow.auto.create.topics=false} only guards a
 * consumer - the first produce to an undeclared topic still creates it, with one partition - so both
 * topics are declared here rather than left to that default.
 */
@Configuration
public class ProcessorTopicsConfig {

	private static final int ENRICHED_PARTITIONS = 20;
	private static final int DLT_PARTITIONS = 1;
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
	public NewTopic processorDltTopic() {
		return TopicBuilder.name(Topics.PROCESSOR_DLT)
				.partitions(DLT_PARTITIONS)
				.replicas(REPLICATION_FACTOR)
				.build();
	}
}

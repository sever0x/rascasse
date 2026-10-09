package io.github.sever0x.opentelemetry.replay.messaging.config;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Arrays;

@Configuration
public class KafkaTopicsConfig {

	private static final int DRIVER_PARTITIONS = 20;
	private static final int SESSION_PARTITIONS = 1;
	private static final short REPLICATION_FACTOR = 1;

	private final ReplayProperties properties;

	public KafkaTopicsConfig(ReplayProperties properties) {
		this.properties = properties;
	}

	@Bean
	public KafkaAdmin.NewTopics replayTopics() {
		NewTopic[] topics = Arrays.stream(StreamType.values())
				.map(this::toTopic)
				.toArray(NewTopic[]::new);
		return new KafkaAdmin.NewTopics(topics);
	}

	/**
	 * The clock of every broadcast, keyed by the session key. Not in the loop above: it is not a stream
	 * of the archive and has no {@link StreamType}. One partition, like the session-keyed streams: a
	 * handful of sessions are on air at once, and the partition keeps the ticks of one in order.
	 */
	@Bean
	public NewTopic broadcastClockTopic() {
		return TopicBuilder
				.name(Topics.BROADCAST_CLOCK)
				.partitions(SESSION_PARTITIONS)
				.replicas(REPLICATION_FACTOR)
				.build();
	}

	/**
	 * A chunked stream keeps its records for {@code replay.telemetry-retention} only; every other topic
	 * keeps the broker default.
	 */
	private NewTopic toTopic(StreamType type) {
		int partitions = type.partitionKey() == StreamType.PartKey.DRIVER ? DRIVER_PARTITIONS : SESSION_PARTITIONS;
		TopicBuilder topic = TopicBuilder
				.name(type.topic())
				.partitions(partitions)
				.replicas(REPLICATION_FACTOR);
		if (type.chunked()) {
			topic.config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(properties.getTelemetryRetention().toMillis()));
		}
		return topic.build();
	}
}

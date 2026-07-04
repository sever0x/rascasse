package io.github.sever0x.opentelemetry.replay.messaging.config;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import org.apache.kafka.clients.admin.NewTopic;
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

	@Bean
	public KafkaAdmin.NewTopics replayTopics() {
		NewTopic[] topics = Arrays.stream(StreamType.values())
				.map(this::toTopic)
				.toArray(NewTopic[]::new);
		return new KafkaAdmin.NewTopics(topics);
	}

	private NewTopic toTopic(StreamType type) {
		int partitions = type.partitionKey() == StreamType.PartKey.DRIVER ? DRIVER_PARTITIONS : SESSION_PARTITIONS;
		return TopicBuilder
				.name(type.id() + ".raw")
				.partitions(partitions)
				.replicas(REPLICATION_FACTOR)
				.build();
	}
}

package io.github.sever0x.opentelemetry.replay.messaging.config;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Collection;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The topics replay declares: one per {@link StreamType}, and {@code broadcast.clock}, which is not a
 * stream of the archive and so is declared by a bean of its own. The admin below reads the context
 * the way the real one does before it creates anything; no broker is needed.
 */
class KafkaTopicsConfigTest {

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
			.withUserConfiguration(KafkaTopicsConfig.class)
			.withBean(DeclaredTopics.class);

	@Test
	void broadcastClockTopicIsDeclaredWithOnePartition() {
		runner.run(context -> {
			Collection<NewTopic> declared = context.getBean(DeclaredTopics.class).declared();

			assertThat(declared).filteredOn(topic -> Topics.BROADCAST_CLOCK.equals(topic.name()))
					.singleElement()
					.satisfies(topic -> {
						assertThat(topic.numPartitions()).isEqualTo(1);
						assertThat(topic.replicationFactor()).isEqualTo((short) 1);
					});
			assertThat(declared).hasSize(StreamType.values().length + 1);
			assertThat(context.getBeansOfType(NewTopic.class).values())
					.extracting(NewTopic::name)
					.containsExactly(Topics.BROADCAST_CLOCK);
		});
	}

	@Test
	void bothNewTopicsAreDeclaredWithOnePartition() {
		runner.run(context -> assertThat(context.getBean(DeclaredTopics.class).declared())
				.filteredOn(topic -> topic.name().equals("championship_drivers_before.raw")
						|| topic.name().equals("championship_teams_before.raw"))
				.hasSize(2)
				.allSatisfy(topic -> assertThat(topic.numPartitions()).isEqualTo(1)));
	}

	/** Exposes what {@link KafkaAdmin} collects from the context: every {@code NewTopic} and {@code NewTopics} bean. */
	static final class DeclaredTopics extends KafkaAdmin {

		DeclaredTopics() {
			super(Map.of());
		}

		Collection<NewTopic> declared() {
			return newTopics();
		}
	}
}

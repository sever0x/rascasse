package io.github.sever0x.opentelemetry.processor;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.awaitility.Awaitility;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Creates topics on a test broker and returns only when every partition has a leader.
 *
 * <p>{@code createTopics} completes before the partitions have leaders. A record sent in that window
 * gets {@code NOT_LEADER_OR_FOLLOWER}. When that record is the first batch of an idempotent producer on
 * its partition and a later batch lands first, every retry of it answers
 * {@code OUT_OF_ORDER_SEQUENCE_NUMBER}. The Java client retries that error until {@code delivery.timeout.ms}
 * (two minutes by default), so {@code flush()} blocks that long and the batch is then lost.
 */
final class BrokerTopics {

	private BrokerTopics() {
	}

	static void createAndAwaitLeaders(String bootstrapServers, List<NewTopic> topics) throws Exception {
		List<String> names = topics.stream().map(NewTopic::name).toList();
		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
			admin.createTopics(topics).all().get(60, TimeUnit.SECONDS);
			Awaitility.await()
					.atMost(Duration.ofSeconds(60))
					.pollInterval(Duration.ofMillis(100))
					.ignoreExceptions()
					.until(() -> everyPartitionHasLeader(admin.describeTopics(names).allTopicNames().get(10, TimeUnit.SECONDS)));
		}
	}

	private static boolean everyPartitionHasLeader(Map<String, TopicDescription> descriptions) {
		return descriptions.values().stream()
				.flatMap(description -> description.partitions().stream())
				.allMatch(partition -> hasLeader(partition.leader()));
	}

	private static boolean hasLeader(Node leader) {
		return leader != null && !leader.isEmpty();
	}
}

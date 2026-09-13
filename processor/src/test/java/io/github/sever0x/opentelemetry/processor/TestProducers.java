package io.github.sever0x.opentelemetry.processor;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;

/**
 * Producer settings for a test that writes into topics it has just created.
 *
 * <p>A fresh partition answers {@code NOT_LEADER_OR_FOLLOWER} for a short time after
 * {@code createTopics} completes, even when {@code describeTopics} already names a leader. If that
 * error hits the first batch of an idempotent producer while a later batch lands, every retry of the
 * first batch answers {@code OUT_OF_ORDER_SEQUENCE_NUMBER} until {@code delivery.timeout.ms} expires it
 * (KAFKA-14359, open in kafka-clients 4.2.1). Idempotence is therefore off. One request in flight
 * keeps the order within a partition across retries; a retry after a lost response can still write a
 * record twice.
 */
final class TestProducers {

	private TestProducers() {
	}

	static Map<String, Object> config(String bootstrapServers) {
		return Map.of(
				ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
				ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
				ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
				ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false,
				ProducerConfig.ACKS_CONFIG, "all",
				ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1,
				ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 60_000);
	}
}

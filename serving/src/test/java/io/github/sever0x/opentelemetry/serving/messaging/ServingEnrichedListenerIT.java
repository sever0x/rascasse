package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.verify;

/**
 * The listener end to end on an in-process broker, so the wiring - topic name, deserializer, the
 * listener itself - is proven without Docker.
 */
@SpringBootTest(properties = "serving.bucket=test-bucket")
@EmbeddedKafka(partitions = 1, topics = Topics.LEADERBOARD_ENRICHED,
		bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ServingEnrichedListenerIT {

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	@MockitoBean
	LeaderboardStore store;

	@Value("${spring.kafka.bootstrap-servers}")
	private String brokers;

	@Test
	void appliesARowProducedOnTheEnrichedTopic() {
		EnrichedRow row = new EnrichedRow(9094, 44, RUN, 1, RUN,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 0, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);

		Properties producerProps = new Properties();
		producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
		producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);

		try (KafkaProducer<String, EnrichedRow> producer = new KafkaProducer<>(producerProps)) {
			producer.send(new ProducerRecord<>(Topics.LEADERBOARD_ENRICHED, "9094:44", row));
		}

		await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> verify(store).apply(row));
	}
}

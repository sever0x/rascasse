package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.ResultRow;
import io.github.sever0x.opentelemetry.event.ResultStatus;
import io.github.sever0x.opentelemetry.event.SessionPhase;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import io.github.sever0x.opentelemetry.serving.store.SessionStore;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The four session listeners on an in-process broker. The shipped configuration reads every value
 * into {@code EnrichedRow}; each of these listeners overrides that type for its own consumer, and
 * only a real consumer shows the override took.
 */
@SpringBootTest(properties = "serving.bucket=test-bucket")
@EmbeddedKafka(partitions = 1, topics = {Topics.SESSION_STATE, Topics.SESSION_FEED, Topics.SESSION_RESULTS, Topics.SESSION_LAPS},
		bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ServingSessionListenerIT {

	private static final Instant RUN = Instant.parse("2026-09-30T09:00:00Z");

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:10:00Z");

	@MockitoBean
	SessionStore sessionStore;

	@Value("${spring.kafka.bootstrap-servers}")
	private String brokers;

	@Test
	void eachTopicIsReadIntoItsOwnType() {
		when(sessionStore.applyState(any())).thenReturn(ApplyResult.APPLIED);
		when(sessionStore.applyFeedEvent(any())).thenReturn(ApplyResult.APPLIED);
		when(sessionStore.applyResults(any())).thenReturn(ApplyResult.APPLIED);
		when(sessionStore.applyLaps(any())).thenReturn(ApplyResult.APPLIED);
		SessionState state = new SessionState(9094, RUN, 3, EVENT_TIME, SessionPhase.STARTED, null, null, null, null,
				TrackFlag.YELLOW, List.of(4), true, null, null, List.of(), Map.of(), null);
		FeedEvent event = new FeedEvent(9094, RUN, "3f2a", EVENT_TIME, FeedKind.BLUE_FLAG, 12, List.of(20),
				"WAVED BLUE FLAG FOR CAR 20 (MAG)", "BLUE", null, null, null, null, null);
		SessionResults results = new SessionResults(9094, RUN, 1, EVENT_TIME,
				List.of(new ResultRow(1, 1, 78, "1:48:51.980", null, 25.0, null, null, null, ResultStatus.CLASSIFIED)),
				List.of(), List.of(), List.of());
		LapProgress laps = new LapProgress(9094, 44, RUN, 2, 33, Arrays.asList("19.760", null, null),
				Arrays.asList(List.of(2049, 2051), null, null));

		Properties producerProps = new Properties();
		producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
		producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);

		try (KafkaProducer<String, Object> producer = new KafkaProducer<>(producerProps)) {
			producer.send(new ProducerRecord<>(Topics.SESSION_STATE, "9094", state));
			producer.send(new ProducerRecord<>(Topics.SESSION_FEED, "9094", event));
			producer.send(new ProducerRecord<>(Topics.SESSION_RESULTS, "9094", results));
			producer.send(new ProducerRecord<>(Topics.SESSION_LAPS, "9094:44", laps));
		}

		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
			verify(sessionStore).applyState(state);
			verify(sessionStore).applyFeedEvent(event);
			verify(sessionStore).applyResults(results);
			verify(sessionStore).applyLaps(laps);
		});
	}
}

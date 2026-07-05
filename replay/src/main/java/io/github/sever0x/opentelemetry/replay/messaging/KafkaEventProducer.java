package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.event.RawEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@ConditionalOnProperty(name = "replay.sink", havingValue = "kafka", matchIfMissing = true)
@Component
public class KafkaEventProducer implements EventSink {

	private final Logger LOG = LoggerFactory.getLogger(KafkaEventProducer.class);
	private final KafkaTemplate<String, RawEvent> kafkaTemplate;

	public KafkaEventProducer(KafkaTemplate<String, RawEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@Override
	public void send(RawEvent event) {
		String key = event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
		kafkaTemplate.send(event.type() + ".raw", key, event).exceptionally(ex -> {
			LOG.error("Kafka exception", ex);
			return null;
		});
	}
}

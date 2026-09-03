package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.event.RawEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Produces the broadcast into Kafka: topic {@code <type>.raw}, key per the stream's partition key
 * (DESIGN-phase2-replay §4). Sends are asynchronous and at-least-once ({@code acks=all}); delivery
 * outcomes are tallied and reported by {@link #flush()} at the end of the broadcast.
 */
@ConditionalOnProperty(name = "replay.sink", havingValue = "kafka", matchIfMissing = true)
@Component
public class KafkaEventProducer implements EventSink {

	private static final Logger LOG = LoggerFactory.getLogger(KafkaEventProducer.class);

	private final KafkaTemplate<String, RawEvent> kafkaTemplate;

	private final AtomicLong sent = new AtomicLong();
	private final AtomicLong failed = new AtomicLong();

	public KafkaEventProducer(KafkaTemplate<String, RawEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@Override
	public void send(RawEvent event) {
		String topic = event.type() + ".raw";
		String key = event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
		sent.incrementAndGet();
		kafkaTemplate.send(topic, key, event).exceptionally(ex -> {
			// A broker outage fails every in-flight record: log the first in full, then count the
			// rest so one bad minute cannot bury the run's own output under a million stack traces.
			if (failed.incrementAndGet() == 1) {
				LOG.error("Kafka send failed for topic {} key {}; further failures are counted, not logged", topic, key, ex);
			}
			return null;
		});
	}

	/**
	 * Waits for the producer's buffer to drain - the callbacks above have all run by the time this
	 * returns - and states the outcome, so a broadcast that lost records says so instead of ending
	 * on a silent success.
	 */
	@Override
	public void flush() {
		kafkaTemplate.flush();
		long total = sent.get();
		long lost = failed.get();
		if (lost > 0) {
			LOG.error("Broadcast finished: {} of {} record(s) were NOT delivered to Kafka", lost, total);
		} else {
			LOG.info("Broadcast finished: {} record(s) delivered to Kafka", total);
		}
	}
}

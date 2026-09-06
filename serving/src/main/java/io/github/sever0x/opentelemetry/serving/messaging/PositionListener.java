package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.serving.store.DriverPosition;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Turns the log of position changes into state: 300 events of a race collapse into 20 rows of the
 * current order.
 *
 * <p>The Kafka key is not read. {@code position} is DRIVER-keyed, so the envelope already carries
 * the driver number - which is the point of the envelope: neither topic nor key is a dependency.
 */
@Component
public class PositionListener {

	private static final Logger LOG = LoggerFactory.getLogger(PositionListener.class);

	private final LeaderboardStore store;

	public PositionListener(LeaderboardStore store) {
		this.store = store;
	}

	@KafkaListener(topics = "#{T(io.github.sever0x.opentelemetry.data.storage.manifest.StreamType).POSITION.topic()}")
	public void onPosition(RawEvent event) {
		Integer position = Payload.intField(event.payload(), "position");
		// The event time is checked with the other two because the store raises on a null one, and a
		// raise here holds the partition: the container retries a failed record until it succeeds.
		if (event.driverNumber() == null || position == null || event.eventTime() == null) {
			LOG.warn("Skipping position event without driver number, position or event time: {}", event);
			return;
		}
		store.upsertPosition(new DriverPosition(event.sessionKey(), event.driverNumber(), position, event.eventTime(), event.runId()));
	}
}

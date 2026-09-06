package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.serving.store.DriverIdentity;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * Keeps the roster: 20 records fired once as a snapshot before the broadcast, so the table shows
 * names and team colours instead of bare car numbers.
 *
 * <p>Not the mirror image of {@code PositionListener}. {@code drivers} is declared SESSION-keyed in
 * the catalog, so the envelope's {@code driverNumber} is {@code null} and the Kafka key is the
 * session; the number has to come out of the payload, or the row has no primary key (§4).
 *
 * <p>This is also why the group reads from {@code earliest}: the roster goes out once, before the
 * timeline starts, and a consumer joining with {@code latest} would never see it.
 */
@Component
public class DriversListener {

	private static final Logger LOG = LoggerFactory.getLogger(DriversListener.class);

	private final LeaderboardStore store;

	public DriversListener(LeaderboardStore store) {
		this.store = store;
	}

	@KafkaListener(topics = "#{T(io.github.sever0x.opentelemetry.data.storage.manifest.StreamType).DRIVERS.topic()}")
	public void onDriver(RawEvent event) {
		JsonNode payload = event.payload();
		Integer driverNumber = Payload.intField(payload, "driver_number");
		if (driverNumber == null) {
			LOG.warn("Skipping roster entry without a driver number: {}", event);
			return;
		}
		store.upsertIdentity(new DriverIdentity(
				event.sessionKey(),
				driverNumber,
				Payload.stringField(payload, "name_acronym"),
				Payload.stringField(payload, "full_name"),
				Payload.stringField(payload, "team_name"),
				Payload.stringField(payload, "team_colour")
		));
	}
}

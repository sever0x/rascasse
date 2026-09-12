package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** The read plane's one listener: applies every row the processor writes to the store. */
@Component
public class EnrichedListener {

	private final LeaderboardStore store;

	public EnrichedListener(LeaderboardStore store) {
		this.store = store;
	}

	@KafkaListener(topics = Topics.LEADERBOARD_ENRICHED)
	public void onEnrichedRow(EnrichedRow row) {
		store.apply(row);
	}
}

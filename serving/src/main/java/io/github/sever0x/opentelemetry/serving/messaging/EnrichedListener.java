package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import io.github.sever0x.opentelemetry.serving.web.LeaderboardStream;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * The read plane's one listener: applies every row the processor writes to the store, then routes
 * the result into the live stream.
 *
 * <p>No {@code concurrency} is set, so this runs on one thread: the stream sees {@code APPLIED} for
 * a session's rows before it ever sees a later {@code NEW_RUN}, in the order the store answered
 * them.
 */
@Component
public class EnrichedListener {

	private final LeaderboardStore store;
	private final LeaderboardStream stream;

	public EnrichedListener(LeaderboardStore store, LeaderboardStream stream) {
		this.store = store;
		this.stream = stream;
	}

	@KafkaListener(topics = Topics.LEADERBOARD_ENRICHED)
	public void onEnrichedRow(EnrichedRow row) {
		ApplyResult result = store.apply(row);
		switch (result) {
			// The store wrote the row, so subscribers of this session are behind by exactly it.
			case APPLIED -> stream.onApplied(row);
			// A newer run replaced the session: a delta would be merged into the old run's table, so
			// every subscriber is sent the whole table instead.
			case NEW_RUN -> stream.onNewRun(row.sessionKey());
			// The store already holds this row or a newer one; there is nothing for a viewer to see.
			case REFUSED -> {
			}
		}
	}
}

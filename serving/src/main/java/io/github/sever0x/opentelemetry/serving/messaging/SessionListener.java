package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import io.github.sever0x.opentelemetry.serving.store.SessionStore;
import io.github.sever0x.opentelemetry.serving.web.LeaderboardStream;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Applies the session state, the feed, the results and the open laps the processor writes, then routes each result
 * into the live stream the same way {@link EnrichedListener} routes rows.
 *
 * <p>Each topic has its own consumer in group {@code serving}, on one thread, and each overrides the
 * value type that {@code application.yaml} sets for {@code leaderboard.enriched}. The five topics
 * need no order between them: the run marker in the store decides which run a record belongs to,
 * and the first record of a newer run - on any of the five - answers {@code NEW_RUN}.
 */
@Component
public class SessionListener {

	private final SessionStore store;
	private final LeaderboardStream stream;

	public SessionListener(SessionStore store, LeaderboardStream stream) {
		this.store = store;
		this.stream = stream;
	}

	@KafkaListener(topics = Topics.SESSION_STATE, concurrency = "1",
			properties = "spring.json.value.default.type=io.github.sever0x.opentelemetry.event.SessionState")
	public void onState(SessionState state) {
		route(store.applyState(state), state.sessionKey(), () -> stream.onSessionApplied(state));
	}

	@KafkaListener(topics = Topics.SESSION_FEED, concurrency = "1",
			properties = "spring.json.value.default.type=io.github.sever0x.opentelemetry.event.FeedEvent")
	public void onFeedEvent(FeedEvent event) {
		route(store.applyFeedEvent(event), event.sessionKey(), () -> stream.onFeedApplied(event));
	}

	@KafkaListener(topics = Topics.SESSION_RESULTS, concurrency = "1",
			properties = "spring.json.value.default.type=io.github.sever0x.opentelemetry.event.SessionResults")
	public void onResults(SessionResults results) {
		route(store.applyResults(results), results.sessionKey(), () -> stream.onResultsApplied(results));
	}

	@KafkaListener(topics = Topics.SESSION_LAPS, concurrency = "1",
			properties = "spring.json.value.default.type=io.github.sever0x.opentelemetry.event.LapProgress")
	public void onLaps(LapProgress progress) {
		route(store.applyLaps(progress), progress.sessionKey(), () -> stream.onLapsApplied(progress));
	}

	private void route(ApplyResult result, long sessionKey, Runnable onApplied) {
		switch (result) {
			case APPLIED -> onApplied.run();
			// The store wiped the older run on all five paths, so every subscriber gets the whole
			// session again rather than one part of the new run beside the other parts of the old.
			case NEW_RUN -> stream.onNewRun(sessionKey);
			case REFUSED -> {
			}
		}
	}
}

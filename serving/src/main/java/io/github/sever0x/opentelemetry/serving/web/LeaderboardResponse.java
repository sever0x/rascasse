package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import jakarta.annotation.Nullable;

import java.util.List;

/**
 * The leaderboard answer: the rows, the session state, the latest feed events, the results, and the
 * status that says why they look the way they do. {@code session} and {@code results} are
 * {@code null} until the processor sent one.
 */
public record LeaderboardResponse(BroadcastStatus status, List<EnrichedRow> rows, @Nullable SessionState session,
		List<FeedEvent> feed, @Nullable SessionResults results) {

	/** The answer for a session whose read-model was just cleared. */
	static LeaderboardResponse empty(BroadcastStatus status) {
		return new LeaderboardResponse(status, List.of(), null, List.of(), null);
	}
}

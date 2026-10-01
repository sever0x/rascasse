package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * The read-model of a session beside its rows: the session state, the results, the feed and each
 * driver's open lap. All four sit under the same run marker as the rows of {@link LeaderboardStore}, so a record of an
 * older run is refused here too, and the first record of a newer run - on any of the five paths -
 * wipes what the older run left on all of them.
 */
public interface SessionStore {

	/**
	 * Applies the state if its {@code (runId, version)} is newer than the stored one. An equal
	 * {@code version} is written only when the body differs.
	 */
	ApplyResult applyState(SessionState state);

	/** Applies the results by the same rule as {@link #applyState}. */
	ApplyResult applyResults(SessionResults results);

	/**
	 * Adds one event to the feed. A repeat of an event already held answers {@code REFUSED}. The feed
	 * keeps the latest 1000 events by event time; an event older than all of them is dropped and
	 * answers {@code REFUSED} too.
	 */
	ApplyResult applyFeedEvent(FeedEvent event);

	/** Applies one driver's open lap by the same rule as {@link #applyState}, per driver. */
	ApplyResult applyLaps(LapProgress progress);

	/** The open lap of every driver the session holds one for, in no order. */
	List<LapProgress> laps(long sessionKey);

	/** The latest {@code limit} events of the session, oldest first. */
	List<FeedEvent> feedSnapshot(long sessionKey, int limit);

	Optional<SessionState> state(long sessionKey);

	Optional<SessionResults> results(long sessionKey);

	/**
	 * The session's run marker: the run the read-model holds, or one millisecond past it after a
	 * reset. Empty for a session never written.
	 */
	Optional<Instant> run(long sessionKey);
}

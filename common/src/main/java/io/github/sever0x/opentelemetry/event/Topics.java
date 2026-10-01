package io.github.sever0x.opentelemetry.event;

/** Names of the Kafka topics that carry a session's data past the per-stream {@code <stream>.raw} set. */
public final class Topics {

	/** Where the processor publishes one row per driver, per session. */
	public static final String LEADERBOARD_ENRICHED = "leaderboard.enriched";

	/** Carries the {@link SessionState} of each session, keyed by the session key. */
	public static final String SESSION_STATE = "session.state";

	/** Carries each {@link FeedEvent} of a session, keyed by the session key. */
	public static final String SESSION_FEED = "session.feed";

	/** Carries the {@link SessionResults} of each session, keyed by the session key. */
	public static final String SESSION_RESULTS = "session.results";

	/** Carries the {@link LapProgress} of each driver, keyed by {@code "<sessionKey>:<driverNumber>"}. */
	public static final String SESSION_LAPS = "session.laps";

	/** Carries each {@link BroadcastTick} of a session, keyed by the session key. Replay declares it. */
	public static final String BROADCAST_CLOCK = "broadcast.clock";

	/** Where a record the processor could not deserialize is recovered to. */
	public static final String PROCESSOR_DLT = "processor.dlt";

	private Topics() {
	}
}

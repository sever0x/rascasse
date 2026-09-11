package io.github.sever0x.opentelemetry.event;

/** Names of the Kafka topics that carry a session's data past the per-stream {@code <stream>.raw} set. */
public final class Topics {

	/** Where the processor publishes one row per driver, per session. */
	public static final String LEADERBOARD_ENRICHED = "leaderboard.enriched";

	/** Where a record the processor could not deserialize is recovered to. */
	public static final String PROCESSOR_DLT = "processor.dlt";

	private Topics() {
	}
}

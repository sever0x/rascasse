package io.github.sever0x.opentelemetry.serving.web;

/**
 * The window a test opens around a subscriber's own read of the store and replay's status, to land
 * an update or a run change inside it. Production takes no action in either method: the two calls
 * simply mark where that window is.
 */
public interface SnapshotRaceHook {

	/** Called just before {@link LeaderboardStream#subscribe} reads the store and replay's status. */
	default void beforeRead(long sessionKey) {
	}

	/** Called just after, before the subscriber's own lock section decides what to send. */
	default void afterRead(long sessionKey) {
	}
}

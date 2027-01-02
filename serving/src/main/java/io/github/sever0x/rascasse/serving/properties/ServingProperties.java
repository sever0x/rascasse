package io.github.sever0x.rascasse.serving.properties;

import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "serving")
public class ServingProperties {

	/**
	 * Archive bucket the session picker lists from; the read plane never writes to it.
	 *
	 * <p>No default on purpose: a silent one would list a bucket nobody wrote, and the picker would
	 * come up empty instead of the startup failing on the missing property.
	 */
	@NotBlank
	private String bucket;

	private final Replay replay = new Replay();

	private final Stream stream = new Stream();

	private final Sessions sessions = new Sessions();

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
	}

	public Replay getReplay() {
		return replay;
	}

	public Stream getStream() {
		return stream;
	}

	public Sessions getSessions() {
		return sessions;
	}

	/** Where the broadcast trigger lives and how long a viewer's request may wait on it. */
	public static class Replay {

		@NotBlank
		private String baseUrl = "http://localhost:8081";

		/**
		 * Connect and read timeout for the trigger. Short on purpose: the call sits in the thread
		 * handling a leaderboard GET, and a replay that is down must not hold the viewer's request.
		 */
		private Duration timeout = Duration.ofSeconds(2);

		/**
		 * Connect and read timeout for the stop, and for nothing else. Long on purpose: replay holds
		 * a stop request until the broadcast has unwound and drained, which it allows ten seconds
		 * for, so a short timeout would report failure on a stop that worked.
		 *
		 * <p>The start that follows a stop stays on the short client. It answers at once, and the
		 * same call serves the poll path, where this budget would hold a viewer's request.
		 */
		private Duration lifecycleTimeout = Duration.ofSeconds(15);

		/** Shortest gap between two triggers of the same session. */
		private Duration triggerWindow = Duration.ofSeconds(10);

		public String getBaseUrl() {
			return baseUrl;
		}

		public void setBaseUrl(String baseUrl) {
			this.baseUrl = baseUrl;
		}

		public Duration getTimeout() {
			return timeout;
		}

		public void setTimeout(Duration timeout) {
			this.timeout = timeout;
		}

		public Duration getLifecycleTimeout() {
			return lifecycleTimeout;
		}

		public void setLifecycleTimeout(Duration lifecycleTimeout) {
			this.lifecycleTimeout = lifecycleTimeout;
		}

		public Duration getTriggerWindow() {
			return triggerWindow;
		}

		public void setTriggerWindow(Duration triggerWindow) {
			this.triggerWindow = triggerWindow;
		}
	}

	/** How often the leaderboard stream ticks, checks status and pings, and how long a connection lives. */
	public static class Stream {

		/** How often {@code LeaderboardStream.tick()} runs: the pace of delta frames. */
		private Duration tickInterval = Duration.ofMillis(250);

		/** How often a tick re-reads replay's phase to look for a status change. */
		private Duration statusInterval = Duration.ofSeconds(1);

		/** How often a quiet connection gets an SSE comment to keep it from being taken for dead. */
		private Duration pingInterval = Duration.ofSeconds(15);

		/** {@link org.springframework.web.servlet.mvc.method.annotation.SseEmitter} timeout. */
		private Duration emitterTimeout = Duration.ofMinutes(30);

		/** Off in a test that calls {@code tick()} itself, so nothing else ticks it concurrently. */
		private boolean schedulerEnabled = true;

		/** How many of the latest feed events a snapshot carries. */
		@Positive
		private int feedSnapshotSize = 100;

		public Duration getTickInterval() {
			return tickInterval;
		}

		public void setTickInterval(Duration tickInterval) {
			this.tickInterval = tickInterval;
		}

		public Duration getStatusInterval() {
			return statusInterval;
		}

		public void setStatusInterval(Duration statusInterval) {
			this.statusInterval = statusInterval;
		}

		public Duration getPingInterval() {
			return pingInterval;
		}

		public void setPingInterval(Duration pingInterval) {
			this.pingInterval = pingInterval;
		}

		public Duration getEmitterTimeout() {
			return emitterTimeout;
		}

		public void setEmitterTimeout(Duration emitterTimeout) {
			this.emitterTimeout = emitterTimeout;
		}

		public boolean isSchedulerEnabled() {
			return schedulerEnabled;
		}

		public void setSchedulerEnabled(boolean schedulerEnabled) {
			this.schedulerEnabled = schedulerEnabled;
		}

		public int getFeedSnapshotSize() {
			return feedSnapshotSize;
		}

		public void setFeedSnapshotSize(int feedSnapshotSize) {
			this.feedSnapshotSize = feedSnapshotSize;
		}
	}

	/** Facts about a session the archive does not carry. */
	public static class Sessions {

		private ScheduledLaps scheduledLaps = new ScheduledLaps(null, null);

		public ScheduledLaps getScheduledLaps() {
			return scheduledLaps;
		}

		public void setScheduledLaps(ScheduledLaps scheduledLaps) {
			this.scheduledLaps = scheduledLaps;
		}
	}

	/**
	 * Planned race distances. The data cannot give them: a lapped car's lap counted after the leader
	 * finished makes the highest lap number one more than the distance, and a race can end early.
	 *
	 * @param byCircuit laps by circuit, as the archive index names it, then by session name
	 * @param bySession laps by session key, for a session that ran to another distance than its
	 *                  circuit's; wins over {@code byCircuit}
	 */
	public record ScheduledLaps(Map<String, Map<String, Integer>> byCircuit, Map<Long, Integer> bySession) {

		public ScheduledLaps {
			byCircuit = byCircuit == null ? Map.of() : new HashMap<>(byCircuit);
			bySession = bySession == null ? Map.of() : new HashMap<>(bySession);
		}

		/** The distance of a session, or {@code null} when none is configured. */
		public @Nullable Integer of(long sessionKey, @Nullable String circuit, @Nullable String sessionName) {
			Integer own = bySession.get(sessionKey);
			if (own != null || circuit == null || sessionName == null) {
				return own;
			}
			Map<String, Integer> bySessionName = byCircuit.get(circuit);
			return bySessionName == null ? null : bySessionName.get(sessionName);
		}
	}
}

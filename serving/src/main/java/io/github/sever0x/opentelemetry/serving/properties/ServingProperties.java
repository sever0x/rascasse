package io.github.sever0x.opentelemetry.serving.properties;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "serving")
public class ServingProperties {

	// A typo here would leave no LeaderboardStore bean at all (implementations are
	// @ConditionalOnProperty) and fail startup with an unrelated NoSuchBeanDefinitionException;
	// reject it by name instead, as replay.sink already does.
	@Pattern(regexp = "postgres", message = "serving.store must be 'postgres'")
	private String store = "postgres";

	/**
	 * Archive bucket the session picker lists from; the read plane never writes to it.
	 *
	 * <p>No default on purpose: a silent one would list a bucket nobody wrote, and the picker would
	 * come up empty instead of the startup failing on the missing property.
	 */
	@NotBlank
	private String bucket;

	private final Replay replay = new Replay();

	public String getStore() {
		return store;
	}

	public void setStore(String store) {
		this.store = store;
	}

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
	}

	public Replay getReplay() {
		return replay;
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
}

package io.github.sever0x.opentelemetry.serving.replay;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The serving side of the broadcast trigger: a viewer opening a cold session starts its replay
 * (ADR-0011). Two rules hold this together.
 *
 * <p><b>A failure here must not fail the read.</b> Every call is wrapped and timeouts are short -
 * the trigger runs inside the thread serving a leaderboard GET, so a replay that is down degrades
 * the dashboard to an empty table with a status, never to a 500.
 *
 * <p><b>Idempotence is not enough; frequency matters too.</b> {@code Orchestrator.start} already
 * ignores a second start of a running session, but while the table is still empty every poll - one
 * per second, per tab - would go make that call synchronously. The suppression window keeps the
 * repeat out of the hot path without introducing any real state.
 */
@Component
public class ReplayLauncher {

	private static final Logger LOG = LoggerFactory.getLogger(ReplayLauncher.class);

	/**
	 * How long a {@code running} answer is reused. Polling is per-second and per-tab, while the
	 * answer only changes when a broadcast starts or ends, so this collapses many tabs into roughly
	 * one call a second without letting the status visibly lag.
	 */
	private static final Duration STATUS_TTL = Duration.ofSeconds(1);

	private final ConcurrentHashMap<Long, Instant> lastTriggered = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<Long, CachedStatus> statusCache = new ConcurrentHashMap<>();

	private final RestClient restClient;
	private final Duration triggerWindow;

	public ReplayLauncher(ServingProperties servingProperties) {
		ServingProperties.Replay replay = servingProperties.getReplay();
		SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
		requestFactory.setConnectTimeout(replay.getTimeout());
		requestFactory.setReadTimeout(replay.getTimeout());
		this.restClient = RestClient.builder()
				.baseUrl(replay.getBaseUrl())
				.requestFactory(requestFactory)
				.build();
		this.triggerWindow = replay.getTriggerWindow();
	}

	/**
	 * Asks replay to broadcast the session, at most once per trigger window.
	 *
	 * @return {@code true} if replay accepted the request or one is already in flight for this
	 *         window; {@code false} if replay could not be reached
	 */
	public boolean trigger(long sessionKey) {
		Instant now = Instant.now();
		Instant previous = lastTriggered.get(sessionKey);
		if (previous != null && previous.plus(triggerWindow).isAfter(now)) {
			return true;
		}
		// Recorded before the call, not after: the point is to stop the next poll from making the
		// same synchronous call, and that holds whether this one succeeds or times out.
		lastTriggered.put(sessionKey, now);
		try {
			restClient.post().uri("/replay/{sessionKey}", sessionKey).retrieve().toBodilessEntity();
			LOG.info("Triggered the broadcast of session {}", sessionKey);
			return true;
		} catch (Exception e) {
			LOG.warn("Could not trigger the broadcast of session {}: {}", sessionKey, e.toString());
			return false;
		}
	}

	/**
	 * Whether replay currently has this session on air.
	 *
	 * @return empty if replay could not be reached - which the caller reports as a status of its
	 *         own rather than guessing between "starting" and "finished"
	 */
	public Optional<Boolean> isRunning(long sessionKey) {
		CachedStatus cached = statusCache.get(sessionKey);
		if (cached != null && cached.expiresAt.isAfter(Instant.now())) {
			return Optional.of(cached.running);
		}
		try {
			ReplayStatus status = restClient.get()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.body(ReplayStatus.class);
			boolean running = status != null && status.running();
			statusCache.put(sessionKey, new CachedStatus(running, Instant.now().plus(STATUS_TTL)));
			return Optional.of(running);
		} catch (Exception e) {
			LOG.warn("Could not read the broadcast status of session {}: {}", sessionKey, e.toString());
			return Optional.empty();
		}
	}

	/** The body of {@code GET /replay/{sessionKey}}. */
	private record ReplayStatus(boolean running) {}

	private record CachedStatus(boolean running, Instant expiresAt) {}
}

package io.github.sever0x.opentelemetry.serving.replay;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The serving side of the broadcast trigger: a viewer opening a session that was never on air starts
 * its replay (ADR-0011), and the restart button stops and starts one on request. Three rules hold
 * this together.
 *
 * <p><b>A failure here must not fail the read.</b> Every call is wrapped and the read timeout is
 * short - the trigger runs inside the thread serving a leaderboard GET, so a replay that is down
 * degrades the dashboard to a table with a status, never to a 500.
 *
 * <p><b>Idempotence is not enough; frequency matters too.</b> {@code Orchestrator.start} already
 * refuses a second start of a running session, but while a session sits idle every poll - one per
 * second, per tab - would go make that call synchronously. The suppression window keeps the repeat
 * out of the hot path without introducing any real state.
 *
 * <p><b>The lifecycle calls are not the hot path.</b> {@link #stop} waits for a broadcast to unwind
 * and drain, which replay allows ten seconds for, so it runs on a second client with a timeout long
 * enough to see that through. On the 2 s client it would time out every time and report failure on a
 * stop that worked. For the same reason {@link #start} and {@link #stop} ignore the suppression
 * window: a restart the viewer asked for must not be swallowed by a poll that ran a second earlier.
 */
@Component
public class ReplayLauncher {

	private static final Logger LOG = LoggerFactory.getLogger(ReplayLauncher.class);

	/**
	 * How long a state answer is reused. Polling is per-second and per-tab, while the answer only
	 * changes when a broadcast starts or ends, so this collapses many tabs into roughly one call a
	 * second without letting the status visibly lag.
	 */
	private static final Duration STATE_TTL = Duration.ofSeconds(1);

	private final ConcurrentHashMap<Long, Instant> lastTriggered = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<Long, CachedState> stateCache = new ConcurrentHashMap<>();

	private final RestClient restClient;
	private final RestClient lifecycleClient;
	private final Duration triggerWindow;

	public ReplayLauncher(ServingProperties servingProperties) {
		ServingProperties.Replay replay = servingProperties.getReplay();
		this.restClient = client(replay.getBaseUrl(), replay.getTimeout());
		this.lifecycleClient = client(replay.getBaseUrl(), replay.getLifecycleTimeout());
		this.triggerWindow = replay.getTriggerWindow();
	}

	private static RestClient client(String baseUrl, Duration timeout) {
		SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
		requestFactory.setConnectTimeout(timeout);
		requestFactory.setReadTimeout(timeout);
		return RestClient.builder().baseUrl(baseUrl).requestFactory(requestFactory).build();
	}

	/**
	 * Asks replay to broadcast the session, at most once per trigger window. The poll path.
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
		return start(sessionKey);
	}

	/**
	 * Asks replay to broadcast the session now, window or no window.
	 *
	 * @return {@code true} if the session is on air as a result - a broadcast that was already
	 *         running (409) counts, since the caller wanted it playing, not necessarily fresh
	 */
	public boolean start(long sessionKey) {
		try {
			restClient.post()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.onStatus(status -> status == HttpStatus.CONFLICT, (request, response) -> {})
					.toBodilessEntity();
			invalidate(sessionKey);
			LOG.info("Triggered the broadcast of session {}", sessionKey);
			return true;
		} catch (Exception e) {
			LOG.warn("Could not trigger the broadcast of session {}: {}", sessionKey, e.toString());
			return false;
		}
	}

	/**
	 * Stops the broadcast and waits for replay to confirm it is really over.
	 *
	 * <p>The confirmation is what makes a restart safe. Replay answers {@code 200} once the thread of
	 * the run has unwound and its sink is drained, {@code 404} if nothing was on air - both mean the
	 * session is free. A {@code 504} means the old run may still be producing, and starting a second
	 * one on top of it would have two broadcasts of one session writing at once.
	 *
	 * @return {@code true} if the session is free to be started again
	 */
	public boolean stop(long sessionKey) {
		try {
			lifecycleClient.delete()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.onStatus(status -> status == HttpStatus.NOT_FOUND, (request, response) -> {})
					.toBodilessEntity();
			invalidate(sessionKey);
			return true;
		} catch (Exception e) {
			LOG.warn("Could not stop the broadcast of session {}: {}", sessionKey, e.toString());
			return false;
		}
	}

	/**
	 * What replay says this session is doing.
	 *
	 * @return empty if replay could not be reached - which the caller reports as a status of its own
	 *         rather than guessing between "never played" and "finished"
	 */
	public Optional<BroadcastState> state(long sessionKey) {
		CachedState cached = stateCache.get(sessionKey);
		if (cached != null && cached.expiresAt.isAfter(Instant.now())) {
			return Optional.of(cached.state);
		}
		try {
			BroadcastState state = restClient.get()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.body(BroadcastState.class);
			if (state == null) {
				return Optional.empty();
			}
			stateCache.put(sessionKey, new CachedState(state, Instant.now().plus(STATE_TTL)));
			return Optional.of(state);
		} catch (Exception e) {
			LOG.warn("Could not read the broadcast state of session {}: {}", sessionKey, e.toString());
			return Optional.empty();
		}
	}

	/** Whether replay currently has this session on air. */
	public Optional<Boolean> isRunning(long sessionKey) {
		return state(sessionKey).map(state -> state.phase() == BroadcastPhase.RUNNING);
	}

	/**
	 * Drops the cached state after a call that changed it. Without this a restart would keep
	 * reporting the phase from before the button was pressed for up to a second.
	 */
	private void invalidate(long sessionKey) {
		stateCache.remove(sessionKey);
	}

	private record CachedState(BroadcastState state, Instant expiresAt) {}
}

package io.github.sever0x.opentelemetry.data.loader.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Single entry point for all calls to the API.
 * Serializes requests so the API's "30 requests/minute" limit is respected
 * across every endpoint, and retries with backoff when the limit is hit anyway.
 */
@Component
public class RateLimitedApiClient {

	private final Logger LOG = LoggerFactory.getLogger(RateLimitedApiClient.class);

	private static final int MAX_REQUESTS_PER_WINDOW = 30;
	private static final Duration WINDOW = Duration.ofMinutes(1);
	/** Slack added when waiting for the window to slide, to absorb clock skew with the server. */
	private static final Duration WINDOW_SLACK = Duration.ofMillis(500);
	/**
	 * The 429 budget is a one-minute window, so backing off less than that risks retrying
	 * into the same exhausted window. Capped at the window length: waiting longer buys nothing.
	 */
	private static final Duration INITIAL_RETRY_BACKOFF = Duration.ofSeconds(15);
	private static final Duration MAX_RETRY_BACKOFF = Duration.ofSeconds(60);
	private static final int MAX_RETRIES = 5;

	private final RestTemplate restTemplate;

	/** Timestamps of the requests sent within the last window, oldest first. */
	private final Deque<Instant> recentRequests = new ArrayDeque<>(MAX_REQUESTS_PER_WINDOW);

	/** Builds its own {@link RestTemplate}; this is the only place in the loader that speaks HTTP. */
	public RateLimitedApiClient() {
		this(new RestTemplate());
	}

	/** Takes the {@link RestTemplate} to send with, so a caller can bind one to a stub server. */
	RateLimitedApiClient(RestTemplate restTemplate) {
		this.restTemplate = restTemplate;
	}

	public synchronized <T> T get(String url, ParameterizedTypeReference<T> responseType) {
		Duration backoff = INITIAL_RETRY_BACKOFF;
		for (int attempt = 0; ; attempt++) {
			awaitNextSlot();
			try {
				ResponseEntity<T> response = restTemplate.exchange(url, HttpMethod.GET, null, responseType);
				return response.getBody();
			} catch (HttpClientErrorException.TooManyRequests e) {
				if (attempt == MAX_RETRIES) {
					throw e;
				}
				Duration delay = retryDelay(e, backoff);
				LOG.warn("Rate limit hit (429), retrying in {}s (attempt {}/{})", delay.toSeconds(), attempt + 1, MAX_RETRIES);
				sleep(delay);
				backoff = backoff.multipliedBy(2);
				if (backoff.compareTo(MAX_RETRY_BACKOFF) > 0) {
					backoff = MAX_RETRY_BACKOFF;
				}
			}
		}
	}

	/**
	 * Sliding-window limiter: at most {@link #MAX_REQUESTS_PER_WINDOW} requests within any
	 * {@link #WINDOW}. Blocks until the oldest tracked request falls out of the window.
	 */
	private void awaitNextSlot() {
		evictExpired();
		while (recentRequests.size() >= MAX_REQUESTS_PER_WINDOW) {
			Duration untilFree = Duration.between(Instant.now(), recentRequests.peekFirst().plus(WINDOW).plus(WINDOW_SLACK));
			if (untilFree.isPositive()) {
				sleep(untilFree);
			}
			evictExpired();
		}
		recentRequests.addLast(Instant.now());
	}

	private void evictExpired() {
		Instant cutoff = Instant.now().minus(WINDOW);
		while (!recentRequests.isEmpty() && recentRequests.peekFirst().isBefore(cutoff)) {
			recentRequests.removeFirst();
		}
	}

	/** Prefers the server's Retry-After hint (delta-seconds form) over the local exponential backoff. */
	private Duration retryDelay(HttpClientErrorException.TooManyRequests e, Duration backoff) {
		HttpHeaders headers = e.getResponseHeaders();
		String retryAfter = headers != null ? headers.getFirst(HttpHeaders.RETRY_AFTER) : null;
		if (retryAfter != null) {
			try {
				return Duration.ofSeconds(Long.parseLong(retryAfter));
			} catch (NumberFormatException ignored) {
				// HTTP-date form or malformed - fall back to the local backoff
			}
		}
		return backoff;
	}

	private void sleep(Duration duration) {
		try {
			Thread.sleep(duration.toMillis());
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while waiting for the OpenF1 rate limiter", e);
		}
	}
}

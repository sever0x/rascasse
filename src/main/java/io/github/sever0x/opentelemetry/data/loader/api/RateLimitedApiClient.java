package io.github.sever0x.opentelemetry.data.loader.api;

import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.time.Instant;

/**
 * Single entry point for all calls to the API.
 * Serializes requests so the API's "3 requests/second" limit is respected
 * across every endpoint, and retries with backoff when the limit is hit anyway.
 */
@Component
public class RateLimitedApiClient {

	private static final Duration MIN_REQUEST_INTERVAL = Duration.ofMillis(350);
	private static final Duration INITIAL_RETRY_BACKOFF = Duration.ofSeconds(1);
	private static final int MAX_RETRIES = 5;

	private final RestTemplate restTemplate = new RestTemplate();

	private Instant lastRequestAt = Instant.EPOCH;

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
				sleep(backoff);
				backoff = backoff.multipliedBy(2);
			}
		}
	}

	private void awaitNextSlot() {
		Duration sinceLastRequest = Duration.between(lastRequestAt, Instant.now());
		Duration remaining = MIN_REQUEST_INTERVAL.minus(sinceLastRequest);
		if (!remaining.isNegative()) {
			sleep(remaining);
		}
		lastRequestAt = Instant.now();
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
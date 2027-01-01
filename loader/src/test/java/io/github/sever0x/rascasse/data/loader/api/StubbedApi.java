package io.github.sever0x.rascasse.data.loader.api;

import org.springframework.web.client.RestTemplate;

/** Builds the real {@link ApiRetriever} over a stubbed {@link RestTemplate}, for tests outside this package. */
public final class StubbedApi {

	private StubbedApi() {
	}

	public static ApiRetriever retrieverOver(RestTemplate restTemplate) {
		return new ApiRetriever(new RateLimitedApiClient(restTemplate));
	}
}

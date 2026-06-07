package io.github.sever0x.opentelemetry.loader.api;

import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class ApiLoader {
	private static String BASE_URL = "https://api.openf1.org/v1";

	private final RestTemplate restTemplate = new RestTemplate();

	public boolean test() {
		String response = restTemplate.getForObject(BASE_URL + "/sessions?year=2023", String.class);
		return response != null;
	}
}

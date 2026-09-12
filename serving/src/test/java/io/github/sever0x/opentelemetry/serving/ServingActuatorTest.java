package io.github.sever0x.opentelemetry.serving;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The two endpoints the phase promises: a health answer for a probe and a metrics page for Prometheus
 * to scrape. Both are read over a real port, because that is where they either exist or do not - a
 * module with no web stack starts happily and publishes neither.
 *
 * <p>Nothing external runs in this test, so the work gates are off and the health indicators of the
 * systems this module talks to are disabled.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.stream.scheduler-enabled=false",
		"management.health.redis.enabled=false",
		"blob-store.local.root-directory=${java.io.tmpdir}/actuator-serving"
})
class ServingActuatorTest {

	@LocalServerPort
	private int port;

	@Test
	void healthIsUp() throws Exception {
		assertThat(get("/actuator/health")).contains("\"status\":\"UP\"");
	}

	@Test
	void prometheusPageCarriesTheApplicationTag() throws Exception {
		assertThat(get("/actuator/prometheus")).contains("application=\"opentelemetry-serving\"");
	}

	private String get(String path) throws Exception {
		HttpResponse<String> response = HttpClient.newHttpClient().send(
				HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
				HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).describedAs("status of %s", path).isEqualTo(200);
		return response.body();
	}
}

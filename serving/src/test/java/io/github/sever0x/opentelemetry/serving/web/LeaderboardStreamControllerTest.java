package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastState;
import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;

/**
 * Drives the endpoint over a real port with a real HTTP client, because that is the only way to see
 * what the wire carries: the retry line the browser reads, the order of the frames, and the
 * connection staying open.
 *
 * <p>The read-model, replay and the archive are mocked, so no container and no broker are involved.
 * The scheduler is off: this test calls {@link LeaderboardStream#tick()} itself, so nothing else
 * writes to the connection while it reads.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.stream.scheduler-enabled=false",
		"serving.stream.ping-interval=1ms",
		"serving.stream.emitter-timeout=10s",
		"blob-store.local.root-directory=${java.io.tmpdir}/t4-stream-controller"
})
class LeaderboardStreamControllerTest {

	private static final long SESSION = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00Z");

	@LocalServerPort
	private int port;

	@Autowired
	private LeaderboardStream stream;

	@MockitoBean
	private LeaderboardStore store;

	@MockitoBean
	private ReplayLauncher replayLauncher;

	@MockitoBean
	private SessionCatalog sessionCatalog;

	@Test
	void theFirstLinesAreTheRetryHintAndTheSnapshot() throws Exception {
		when(sessionCatalog.isReplayable(SESSION)).thenReturn(true);
		when(store.snapshot(SESSION)).thenReturn(List.of(row(1, 1)));
		when(replayLauncher.state(anyLong())).thenReturn(Optional.of(new BroadcastState(BroadcastPhase.RUNNING, RUN, null)));

		List<String> lines = read(Duration.ofSeconds(2), () -> {
		});

		assertThat(lines.get(0)).isEqualTo("retry:1000");
		assertThat(String.join("\n", lines)).contains("event:snapshot");
	}

	@Test
	void aKeyTheArchiveDoesNotCarryIsNotFound() throws Exception {
		when(sessionCatalog.isReplayable(SESSION)).thenReturn(false);

		HttpResponse<String> response = HttpClient.newHttpClient().send(
				HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/sessions/" + SESSION + "/stream")).build(),
				HttpResponse.BodyHandlers.ofString());

		assertThat(response.statusCode()).isEqualTo(404);
	}

	@Test
	void theStreamStaysOpenAfterAFinishedStatus() throws Exception {
		when(sessionCatalog.isReplayable(SESSION)).thenReturn(true);
		when(store.snapshot(SESSION)).thenReturn(List.of(row(1, 1)));
		when(replayLauncher.state(anyLong())).thenReturn(Optional.of(new BroadcastState(BroadcastPhase.FINISHED, RUN, null)));

		// A row applied after the broadcast finished still reaches the connection: the client is the
		// one that decides to stop watching, and it does not, so the server keeps sending.
		List<String> lines = read(Duration.ofSeconds(2), () -> {
			stream.tick();
			stream.onApplied(row(1, 2));
			stream.tick();
		});

		String body = String.join("\n", lines);
		assertThat(body).contains("event:snapshot");
		assertThat(body).contains("event:delta");
	}

	/**
	 * Collects the lines the stream writes inside one window, running {@code afterConnect} once the
	 * connection is open.
	 *
	 * <p>The window is what ends the read, not the end of the body: an SSE response never ends on its
	 * own, so a blocking read of a fixed number of lines would hang whenever the server sent fewer.
	 * Nothing here waits for an event - the frames under test are already written by the time
	 * {@code afterConnect} returns.
	 */
	private List<String> read(Duration window, Runnable afterConnect) throws IOException, InterruptedException {
		HttpResponse<java.io.InputStream> response = HttpClient.newBuilder()
				.connectTimeout(Duration.ofSeconds(5))
				.build()
				.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/sessions/" + SESSION + "/stream"))
						.header("Accept", "text/event-stream")
						.build(), HttpResponse.BodyHandlers.ofInputStream());

		assertThat(response.statusCode()).isEqualTo(200);
		afterConnect.run();

		List<String> lines = new ArrayList<>();
		Instant deadline = Instant.now().plus(window);
		try (java.io.InputStream body = response.body();
				BufferedReader reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8))) {
			while (Instant.now().isBefore(deadline)) {
				if (!reader.ready()) {
					Thread.onSpinWait();
					continue;
				}
				String line = reader.readLine();
				if (line == null) {
					break;
				}
				if (!line.isBlank()) {
					lines.add(line);
				}
			}
		}
		return lines;
	}

	private static EnrichedRow row(int driverNumber, long version) {
		return new EnrichedRow(SESSION, driverNumber, RUN, version, RUN.plusSeconds(version),
				"VER", "Max Verstappen", "Red Bull Racing", "3671C6", 1, 0, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);
	}
}

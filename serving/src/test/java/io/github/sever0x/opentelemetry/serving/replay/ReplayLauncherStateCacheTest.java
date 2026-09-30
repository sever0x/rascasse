package io.github.sever0x.opentelemetry.serving.replay;

import com.sun.net.httpserver.HttpServer;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How long a state answer is reused, against a stand-in replay on a local port and a clock the test
 * moves. The stream checks the status once per status interval, and the check lands a little after
 * the moment the previous answer was cached: a cache as long as the interval then serves the old
 * playhead to every other check.
 */
class ReplayLauncherStateCacheTest {

	private static final long SESSION = 9094;

	private static final Instant T0 = Instant.parse("2026-09-30T12:00:00Z");

	private HttpServer replay;

	private final AtomicInteger stateReads = new AtomicInteger();

	private final MovableClock clock = new MovableClock();

	private ReplayLauncher launcher;

	@BeforeEach
	void startReplay() throws IOException {
		replay = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
		replay.createContext("/replay/" + SESSION, exchange -> {
			int read = stateReads.incrementAndGet();
			byte[] body = ("{\"phase\":\"running\",\"runId\":\"2026-09-30T11:00:00Z\",\"finishedAt\":null,"
					+ "\"playhead\":\"2023-05-28T13:03:0" + read + "Z\",\"speed\":25,\"telemetry\":false}")
					.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});
		replay.start();

		ServingProperties properties = new ServingProperties();
		properties.setBucket("test-bucket");
		properties.getReplay().setBaseUrl("http://localhost:" + replay.getAddress().getPort());
		properties.getStream().setStatusInterval(Duration.ofSeconds(1));
		launcher = new ReplayLauncher(properties, clock);
	}

	@AfterEach
	void stopReplay() {
		replay.stop(0);
	}

	@Test
	void statusChecksOneIntervalApartReadAFreshState() {
		// The first check starts at T0; its answer is cached a little later, when the call returns.
		clock.set(T0.plusMillis(100));
		Instant first = launcher.state(SESSION).orElseThrow().playhead();

		// The next check starts one status interval after the first one.
		clock.set(T0.plusSeconds(1));
		Instant second = launcher.state(SESSION).orElseThrow().playhead();

		assertThat(stateReads).hasValue(2);
		assertThat(second).isAfter(first);
	}

	@Test
	void pollsInsideHalfAnIntervalShareOneCall() {
		clock.set(T0);
		launcher.state(SESSION);
		clock.set(T0.plusMillis(400));
		launcher.state(SESSION);

		assertThat(stateReads).hasValue(1);
	}

	private static final class MovableClock extends Clock {

		private Instant instant = T0;

		void set(Instant instant) {
			this.instant = instant;
		}

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return this;
		}

		@Override
		public Instant instant() {
			return instant;
		}
	}
}

package io.github.sever0x.opentelemetry.serving.store;

import com.redis.testcontainers.RedisContainer;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The one property the Lua script exists for: two clients racing to apply the same driver never
 * leave a lower version stored, because Redis runs the whole compare-and-set as one atomic step.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.bucket=test-bucket"
})
class RedisConcurrentWriteTest {

	@Container
	@ServiceConnection
	static RedisContainer redis = new RedisContainer(DockerImageName.parse("redis:7.4-alpine"));

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	private static final long SESSION = 700_001;

	private static final int TOTAL_VERSIONS = 200;

	@Autowired
	LeaderboardStore store;

	@Test
	void twoThreadsNeverLeaveALowerVersionStored() throws Exception {
		List<Integer> versions = new ArrayList<>();
		for (int v = 1; v <= TOTAL_VERSIONS; v++) {
			versions.add(v);
		}
		Collections.shuffle(versions, new Random(1));
		List<Integer> half1 = versions.subList(0, TOTAL_VERSIONS / 2);
		List<Integer> half2 = versions.subList(TOTAL_VERSIONS / 2, TOTAL_VERSIONS);

		ExecutorService pool = Executors.newFixedThreadPool(2);
		CountDownLatch go = new CountDownLatch(1);
		try {
			Future<?> f1 = pool.submit(applyAll(half1, go));
			Future<?> f2 = pool.submit(applyAll(half2, go));
			go.countDown();
			f1.get(30, TimeUnit.SECONDS);
			f2.get(30, TimeUnit.SECONDS);
		} finally {
			pool.shutdown();
		}

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(EnrichedRow::version)
				.isEqualTo((long) TOTAL_VERSIONS);
	}

	private Runnable applyAll(List<Integer> versions, CountDownLatch go) {
		return () -> {
			try {
				go.await();
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
			for (int version : versions) {
				store.apply(new EnrichedRow(SESSION, 1, RUN, version, RUN,
						"VER", null, null, null, 1, 0, null, null, null, null, null,
						null, null, null, null, null, null, null, null, null, null, null, null));
			}
		};
	}
}

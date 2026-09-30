package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.junit.jupiter.api.BeforeEach;

/** Builds a {@link LeaderboardStream} whose clock, store, replay and transport the test owns. */
abstract class AbstractStreamTest {

	StreamTestSupport.MutableClock clock;
	StreamTestSupport.FakeStore store;
	StreamTestSupport.FakeLauncher launcher;
	StreamTestSupport.TestHook hook;
	StreamTestSupport.RecordingTransport transport;
	LeaderboardStream stream;
	ServingProperties properties;

	/** Lets a test change a property before the stream reads it. */
	void configure(ServingProperties properties) {
	}

	@BeforeEach
	void setUpStream() {
		clock = new StreamTestSupport.MutableClock();
		store = new StreamTestSupport.FakeStore();
		launcher = new StreamTestSupport.FakeLauncher();
		hook = new StreamTestSupport.TestHook();
		transport = new StreamTestSupport.RecordingTransport();
		properties = StreamTestSupport.properties();
		configure(properties);
		stream = new LeaderboardStream(store, store, launcher, clock, hook, properties, transport);
	}
}

package io.github.sever0x.opentelemetry.serving.web;

import org.junit.jupiter.api.BeforeEach;

/** Builds a {@link LeaderboardStream} whose clock, store, replay and transport the test owns. */
abstract class AbstractStreamTest {

	StreamTestSupport.MutableClock clock;
	StreamTestSupport.FakeStore store;
	StreamTestSupport.FakeLauncher launcher;
	StreamTestSupport.TestHook hook;
	StreamTestSupport.RecordingTransport transport;
	LeaderboardStream stream;

	@BeforeEach
	void setUpStream() {
		clock = new StreamTestSupport.MutableClock();
		store = new StreamTestSupport.FakeStore();
		launcher = new StreamTestSupport.FakeLauncher();
		hook = new StreamTestSupport.TestHook();
		transport = new StreamTestSupport.RecordingTransport();
		stream = new LeaderboardStream(store, launcher, clock, hook, StreamTestSupport.properties(), transport);
	}
}

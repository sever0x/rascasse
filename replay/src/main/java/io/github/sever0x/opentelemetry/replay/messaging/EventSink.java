package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.event.RawEvent;

/**
 * Where a replayed event leaves the service. The seam that lets the broadcast run against Kafka or
 * against the console (see {@code replay.sink}) without the merge pipeline knowing the difference.
 */
@FunctionalInterface
public interface EventSink {

	void send(RawEvent event);

	/**
	 * Blocks until everything handed to {@link #send} has actually left the process, and reports what
	 * failed on the way. Delivery is asynchronous, so without this a broadcast can report success
	 * while records are still buffered - or already lost.
	 */
	default void flush() {
	}
}

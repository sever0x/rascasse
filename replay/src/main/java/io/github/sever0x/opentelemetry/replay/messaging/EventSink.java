package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.RawEvent;

/**
 * Where a replayed event leaves the service. The seam that lets the broadcast run against Kafka or
 * against the console (see {@code replay.sink}) without the merge pipeline knowing the difference.
 */
public interface EventSink {

	void send(RawEvent event);

	/**
	 * Sends the clock of a broadcast. A method of its own, because {@link #send} finds the topic of a
	 * record by its {@code StreamType}, and a tick has none.
	 */
	void sendTick(BroadcastTick tick);

	/**
	 * Blocks until everything handed to {@link #send} has actually left the process, and reports what
	 * failed on the way. Delivery is asynchronous, so without this a broadcast can report success
	 * while records are still buffered - or already lost.
	 */
	default void flush() {
	}
}

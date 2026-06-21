package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.replay.event.RawEvent;

@FunctionalInterface
public interface EventSink {
	void send(RawEvent event);
}

package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.replay.event.RawEvent;
import org.springframework.stereotype.Component;

@Component
public class ConsoleEventSink implements EventSink {
	@Override
	public void send(RawEvent event) {
		System.out.printf("[%s][%s] %s %s%n",
				event.getStreamType().id(), event.getKey(),
				event.getTime() != null ? event.getTime() : "(snapshot)",
				event.getPayload());
	}
}

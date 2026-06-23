package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.event.RawEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class ConsoleEventSink implements EventSink {

	private static final Logger log = LoggerFactory.getLogger(ConsoleEventSink.class);

	@Override
	public void send(RawEvent event) {
		log.info("[{}][{}] {} {}",
				event.getStreamType().id(), event.getKey(),
				event.getTime() != null ? event.getTime() : "(snapshot)",
				event.getPayload());
	}
}

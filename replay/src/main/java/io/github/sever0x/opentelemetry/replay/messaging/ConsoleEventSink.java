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
		log.info("[{}][drv={}] {} {}",
				event.type(), event.driverNumber(),
				event.eventTime() != null ? event.eventTime() : "(snapshot)",
				event.payload());
	}
}

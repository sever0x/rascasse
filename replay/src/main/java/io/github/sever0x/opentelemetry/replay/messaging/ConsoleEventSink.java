package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@ConditionalOnProperty(name = "replay.sink", havingValue = "console")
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

	@Override
	public void sendTick(BroadcastTick tick) {
		log.info("[{}][session={}][run={}] {}", Topics.BROADCAST_CLOCK, tick.sessionKey(), tick.runId(), tick.playhead());
	}
}

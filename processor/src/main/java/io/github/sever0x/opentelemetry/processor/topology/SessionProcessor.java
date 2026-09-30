package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.processor.session.QualifyingRules;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.Record;

public class SessionProcessor implements Processor<String, RawEvent, String, SessionState> {

	public static final String STORE_NAME = "session-state";

	public SessionProcessor(QualifyingRules rules) {
	}

	@Override
	public void process(Record<String, RawEvent> record) {
	}
}

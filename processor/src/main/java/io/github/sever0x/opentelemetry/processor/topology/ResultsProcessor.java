package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.Record;

public class ResultsProcessor implements Processor<String, RawEvent, String, SessionResults> {

	public static final String STORE_NAME = "session-results";

	@Override
	public void process(Record<String, RawEvent> record) {
	}
}

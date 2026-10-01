package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.event.LapProgress;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.Record;

public class LapProgressProcessor implements Processor<String, Object, String, LapProgress> {

	public static final String STORE_NAME = "lap-progress";

	@Override
	public void process(Record<String, Object> record) {
	}
}

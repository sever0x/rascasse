package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import io.github.sever0x.opentelemetry.replay.messaging.KafkaEventProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * With {@code replay.sink} left at its default the Kafka producer is the one sink wired, and the
 * whole graph behind it resolves. Topic creation is off ({@code admin.auto-create=false}) so the
 * context comes up without a running broker.
 */
@SpringBootTest(properties = {"replay.autorun=false", "spring.kafka.admin.auto-create=false"})
class KafkaSinkWiringTest {

	@Autowired
	ApplicationContext context;

	@Test
	void defaultsToTheKafkaSink() {
		assertThat(context.getBeansOfType(EventSink.class).values())
				.singleElement()
				.isInstanceOf(KafkaEventProducer.class);
	}
}

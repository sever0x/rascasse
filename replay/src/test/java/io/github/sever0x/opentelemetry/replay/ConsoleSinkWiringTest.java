package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.replay.messaging.ConsoleEventSink;
import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code replay.sink=console} must leave exactly one sink in the context - the debug path that runs
 * without a broker. Both implementations are {@code @ConditionalOnProperty}, so a mistake there
 * shows up as an ambiguous bean or none at all.
 */
@SpringBootTest(properties = {"replay.sink=console", "replay.autorun=false", "spring.kafka.admin.auto-create=false"})
class ConsoleSinkWiringTest {

	@Autowired
	ApplicationContext context;

	@Test
	void wiresTheConsoleSinkOnly() {
		assertThat(context.getBeansOfType(EventSink.class).values())
				.singleElement()
				.isInstanceOf(ConsoleEventSink.class);
	}
}

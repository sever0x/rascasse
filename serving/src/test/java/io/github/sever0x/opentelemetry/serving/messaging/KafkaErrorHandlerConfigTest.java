package io.github.sever0x.opentelemetry.serving.messaging;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.DefaultErrorHandler;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether the listeners really get the handler this module declares.
 *
 * <p>The wiring is the whole risk. Boot picks a {@code CommonErrorHandler} bean up only if there is
 * exactly one, and hands it to the auto-configured container factory; a second such bean anywhere,
 * or a factory declared by hand, and the listeners fall back to the framework default - which
 * retries ten times with no delay and then commits the record away. Nothing fails when that
 * happens: the fallback is silent, and it shows up months later as rows missing after a database
 * outage.
 */
class KafkaErrorHandlerConfigTest {

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class));

	@Test
	void givesEveryListenerContainerTheDeclaredHandler() {
		runner.withUserConfiguration(KafkaErrorHandlerConfig.class).run(context -> {
			DefaultErrorHandler declared = context.getBean(DefaultErrorHandler.class);

			assertThat(containerErrorHandlerOf(context.getBean(ConcurrentKafkaListenerContainerFactory.class)))
					.isSameAs(declared);
		});
	}

	/**
	 * What the test above is measured against: with no bean the factory sets no handler at all, and
	 * the container is left to install the framework default when it starts. So the handler seen
	 * above is there because this module put it there, not because something always does - and
	 * dropping the bean is a silent change, not a startup failure.
	 */
	@Test
	void setsNoHandlerAtAllWithoutTheBean() {
		runner.run(context -> {
			assertThat(context).doesNotHaveBean(DefaultErrorHandler.class);

			assertThat(containerErrorHandlerOf(context.getBean(ConcurrentKafkaListenerContainerFactory.class)))
					.isNull();
		});
	}

	private static Object containerErrorHandlerOf(ConcurrentKafkaListenerContainerFactory<?, ?> factory) {
		AbstractMessageListenerContainer<?, ?> container = factory.createContainer("position.raw");
		return container.getCommonErrorHandler();
	}
}

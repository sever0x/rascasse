package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.session.QualifyingRules;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The qualifying rules come from configuration: the processor reads no archive to learn them. */
class QualifyingPropertiesTest {

	@Test
	void defaultsAreThe2023Regulation() {
		assertThat(new ProcessorProperties().getQualifying().toRules()).isEqualTo(QualifyingRules.REGULATION_2023);
	}

	@Test
	void rulesBindFromTheProcessorQualifyingProperties() {
		MapConfigurationPropertySource source = new MapConfigurationPropertySource(Map.of(
				"processor.qualifying.part-durations", "12m,10m,8m",
				"processor.qualifying.knockouts", "6,4",
				"processor.qualifying.cars", "22"));

		ProcessorProperties properties = new Binder(source).bind("processor", ProcessorProperties.class).get();

		assertThat(properties.getQualifying().toRules()).isEqualTo(new QualifyingRules(
				List.of(Duration.ofMinutes(12), Duration.ofMinutes(10), Duration.ofMinutes(8)), List.of(6, 4), 22));
	}
}

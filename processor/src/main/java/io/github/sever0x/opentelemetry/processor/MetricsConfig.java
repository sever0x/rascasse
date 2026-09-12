package io.github.sever0x.opentelemetry.processor;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.micrometer.metrics.autoconfigure.MeterRegistryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Tags every meter of this service with its name, so one Prometheus can hold the whole pipeline and a
 * query can still say which service it is asking about.
 *
 * <p>A bean rather than a property: the tag belongs to the registry, and the bean form does not move
 * between Spring Boot versions.
 */
@Configuration(proxyBeanMethods = false)
class MetricsConfig {

	@Bean
	MeterRegistryCustomizer<MeterRegistry> applicationTag(
			@Value("${spring.application.name}") String applicationName) {
		return registry -> registry.config().commonTags("application", applicationName);
	}
}

package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.topology.ProcessorTopology;
import io.github.sever0x.opentelemetry.processor.topology.RawSources;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams
@EnableConfigurationProperties(ProcessorProperties.class)
public class ProcessorApplication {

	public static void main(String[] args) {
		SpringApplication.run(ProcessorApplication.class, args);
	}

	/** Builds the topology once, on the builder Spring hands to Kafka Streams. */
	@Bean
	public RawSources rawSources(StreamsBuilder streamsBuilder, ProcessorProperties properties) {
		return ProcessorTopology.define(streamsBuilder, properties);
	}
}

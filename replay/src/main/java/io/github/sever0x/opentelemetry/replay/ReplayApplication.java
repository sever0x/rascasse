package io.github.sever0x.opentelemetry.replay;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Replay service entry point (phase 2). The pipeline (ManifestReader, StreamReader, KWayMerger,
 * ReplayClock, KafkaEventProducer) is not implemented yet - this is the buildable skeleton from
 * step 0 of the multi-module split. It already gets the shared archive beans from
 * {@code opentelemetry-common} via auto-configuration.
 */
@SpringBootApplication
public class ReplayApplication {

	public static void main(String[] args) {
		SpringApplication.run(ReplayApplication.class, args);
	}
}

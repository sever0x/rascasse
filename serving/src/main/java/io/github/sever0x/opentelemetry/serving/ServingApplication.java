package io.github.sever0x.opentelemetry.serving;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * The read plane: consumes {@code *.raw}, keeps the leaderboard read-model, serves it over REST.
 * Unlike loader and replay this one is a server - it does no work on boot and waits for a viewer.
 */
@SpringBootApplication
@EnableConfigurationProperties(ServingProperties.class)
public class ServingApplication {

	public static void main(String[] args) {
		SpringApplication.run(ServingApplication.class, args);
	}
}

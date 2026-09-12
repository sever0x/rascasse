package io.github.sever0x.opentelemetry.serving;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * The read plane: consumes {@code *.raw}, keeps the leaderboard read-model, serves it over REST.
 * Unlike loader and replay this one is a server - it does no work on boot and waits for a viewer.
 *
 * <p>{@code @EnableScheduling} is what makes {@code @Scheduled} methods run at all - without it
 * they compile and the bean starts, but the scheduled method is never called by anything.
 */
@SpringBootApplication
@EnableConfigurationProperties(ServingProperties.class)
@EnableScheduling
public class ServingApplication {

	public static void main(String[] args) {
		SpringApplication.run(ServingApplication.class, args);
	}
}

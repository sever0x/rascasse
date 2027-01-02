package io.github.sever0x.rascasse.data.loader;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.validation.autoconfigure.ValidationAutoConfiguration;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** Pins what a run may leave out of its configuration and what stops it from starting. */
class IngestionPropertiesTest {

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(ValidationAutoConfiguration.class))
			.withUserConfiguration(Config.class)
			.withPropertyValues("ingestion.bucket=test-bucket", "ingestion.window-duration-minutes=2",
					"ingestion.part-duration-minutes=10");

	@Test
	void refusesToStartWithoutYear() {
		runner.run(context -> assertThat(context).hasFailed().getFailure().rootCause()
				.hasMessageContaining("ingestion").hasMessageContaining("year"));
	}

	@Test
	void refusesANegativeSettleTime() {
		runner.withPropertyValues("ingestion.year=2026", "ingestion.settle-time=-1m")
				.run(context -> assertThat(context).hasFailed());
	}

	@Test
	void takesTheWholeYearOfTheSevenSessionsByDefault() {
		runner.withPropertyValues("ingestion.year=2026").run(context -> {
			IngestionProperties properties = context.getBean(IngestionProperties.class);
			assertThat(properties.getMeetingKeys()).isEmpty();
			assertThat(properties.getSettleTime()).isEqualTo(Duration.ofHours(6));
			assertThat(properties.getSessionNames()).containsExactly("Practice 1", "Practice 2", "Practice 3",
					"Sprint Qualifying", "Sprint", "Qualifying", "Race");
		});
	}

	/** The way to ask for a whole year on the command line while application.yaml lists a meeting. */
	@Test
	void anEmptyMeetingKeysValueMeansTheWholeYear() {
		runner.withPropertyValues("ingestion.year=2026", "ingestion.meeting-keys=")
				.run(context -> assertThat(context.getBean(IngestionProperties.class).getMeetingKeys()).isEmpty());
	}

	@Configuration
	@EnableConfigurationProperties(IngestionProperties.class)
	static class Config {
	}
}

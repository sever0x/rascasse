package io.github.sever0x.rascasse.data.loader;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Runs the archive repairs on startup, each behind its own flag (both off by default). Either flag
 * keeps the load off, so a repair never starts a download.
 */
@Configuration
public class BackfillRunners {

	@Bean
	@ConditionalOnProperty(name = "loader.backfill.sessions", havingValue = "true")
	public CommandLineRunner sessionsBackfillRunner(SessionBackfiller backfiller) {
		return args -> backfiller.backfillSessions();
	}

	@Bean
	@ConditionalOnProperty(name = "loader.backfill.race-grid", havingValue = "true")
	public CommandLineRunner raceGridBackfillRunner(SessionBackfiller backfiller) {
		return args -> backfiller.backfillRaceGrid();
	}
}

package io.github.sever0x.opentelemetry.data.loader;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Runs the derive step on startup when {@code loader.derive.championship-before=true} (default off).
 * It is a runner of its own, not a stage of the load: the load skips a meeting its {@code .lock}
 * marks as done, so a stage inside it would never reach an archive already downloaded. Start it with
 * {@code loader.autorun=false} to derive without calling the API.
 */
@Component
@ConditionalOnProperty(name = "loader.derive.championship-before", havingValue = "true")
public class DeriveRunner implements CommandLineRunner {

	private final ChampionshipBeforeDeriver deriver;
	private final IngestionProperties ingestionProperties;

	public DeriveRunner(ChampionshipBeforeDeriver deriver, IngestionProperties ingestionProperties) {
		this.deriver = deriver;
		this.ingestionProperties = ingestionProperties;
	}

	@Override
	public void run(String... args) {
		deriver.derive(ingestionProperties.getBucket());
	}
}

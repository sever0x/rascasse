package io.github.sever0x.rascasse.data.loader;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Kicks off ingestion on startup. Gated by {@code loader.autorun} (default on) so the batch job
 * does not fire - and reach for the network - when the context is merely loaded, e.g. in tests. A
 * repair run ({@code loader.backfill.*}) takes its place.
 */
@Component
@ConditionalOnProperty(name = "loader.autorun", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(name = {"loader.backfill.sessions", "loader.backfill.race-grid"}, havingValue = "false", matchIfMissing = true)
public class LoaderRunner implements CommandLineRunner {

	private final ApiDataLoader loader;

	public LoaderRunner(ApiDataLoader loader) {
		this.loader = loader;
	}

	@Override
	public void run(String... args) {
		loader.load();
	}
}

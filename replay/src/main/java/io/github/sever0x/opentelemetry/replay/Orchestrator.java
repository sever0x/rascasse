package io.github.sever0x.opentelemetry.replay;

import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
public class Orchestrator implements CommandLineRunner {

	private final ManifestReader manifestReader;

	public Orchestrator(ManifestReader manifestReader) {
		this.manifestReader = manifestReader;
	}

	@Override
	public void run(String... args) throws Exception {
		manifestReader.read4Session();
	}
}

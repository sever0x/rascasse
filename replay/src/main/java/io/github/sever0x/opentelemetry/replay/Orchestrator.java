package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.replay.reader.ManifestReader;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedManifest;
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
		ResolvedManifest manifest = manifestReader.readForSession();
		manifest.streams().forEach(s -> System.out.println(s.type() + " -> " + s.files()));
	}
}

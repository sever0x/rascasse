package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Starts the configured broadcast on boot - the config-driven trigger of phase 2, to be joined by a
 * REST trigger in phase 3. Gated by {@code replay.autorun} (default on) so that merely loading the
 * context does not start a replay: {@code @SpringBootTest} runs {@code CommandLineRunner}s like any
 * other boot, and a test would otherwise open the archive and produce into Kafka for real. Mirrors
 * the same gate on the loader's {@code LoaderRunner}.
 */
@Component
@ConditionalOnProperty(name = "replay.autorun", havingValue = "true", matchIfMissing = true)
public class ReplayRunner implements CommandLineRunner {

	private final Orchestrator orchestrator;

	private final ReplayProperties replayProperties;

	public ReplayRunner(Orchestrator orchestrator, ReplayProperties replayProperties) {
		this.orchestrator = orchestrator;
		this.replayProperties = replayProperties;
	}

	@Override
	public void run(String... args) {
		orchestrator.start(replayProperties.getSessionKey());
	}
}

package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Starts the configured broadcast on boot - the config-driven trigger of phase 2, now the dev path
 * next to {@code ReplayController}'s REST trigger. Gated by {@code replay.autorun}, off by default:
 * {@code @SpringBootTest} runs {@code CommandLineRunner}s like any other boot, so an on-by-default
 * gate would make a test open the archive and produce into Kafka for real.
 */
@Component
@ConditionalOnProperty(name = "replay.autorun", havingValue = "true")
public class ReplayRunner implements CommandLineRunner {

	private static final Logger LOG = LoggerFactory.getLogger(ReplayRunner.class);

	private final Orchestrator orchestrator;

	private final ReplayProperties replayProperties;

	public ReplayRunner(Orchestrator orchestrator, ReplayProperties replayProperties) {
		this.orchestrator = orchestrator;
		this.replayProperties = replayProperties;
	}

	@Override
	public void run(String... args) {
		long sessionKey = replayProperties.getSessionKey();
		LOG.info("Autorun of session {}: {}", sessionKey, orchestrator.start(sessionKey));
	}
}

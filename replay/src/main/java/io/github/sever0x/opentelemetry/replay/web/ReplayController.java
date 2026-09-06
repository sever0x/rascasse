package io.github.sever0x.opentelemetry.replay.web;

import io.github.sever0x.opentelemetry.replay.Orchestrator;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * The REST trigger of phase 3 (ADR-0011), alongside the config-driven start of {@code ReplayRunner}.
 * {@code Orchestrator.start} was written to take the session key as an argument for exactly this.
 */
@RestController
public class ReplayController {

	private final Orchestrator orchestrator;

	public ReplayController(Orchestrator orchestrator) {
		this.orchestrator = orchestrator;
	}

	/**
	 * Starts the broadcast and returns at once - a race is two hours of timeline, so the request
	 * cannot wait for it. Repeating the call while the session is on air is a no-op (ADR-0010), so
	 * a double click or a second tab needs no guard on the caller's side.
	 */
	@PostMapping("/replay/{sessionKey}")
	@ResponseStatus(HttpStatus.ACCEPTED)
	public void start(@PathVariable long sessionKey) {
		orchestrator.start(sessionKey);
	}

	@GetMapping("/replay/{sessionKey}")
	public Map<String, Boolean> status(@PathVariable long sessionKey) {
		return Map.of("running", orchestrator.isRunning(sessionKey));
	}
}

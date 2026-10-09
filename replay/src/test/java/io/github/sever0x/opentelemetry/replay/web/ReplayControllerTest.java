package io.github.sever0x.opentelemetry.replay.web;

import io.github.sever0x.opentelemetry.replay.BroadcastPhase;
import io.github.sever0x.opentelemetry.replay.BroadcastState;
import io.github.sever0x.opentelemetry.replay.Orchestrator;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The status each lifecycle answer turns into. A caller decides on the status alone - serving reads
 * anything but 200 or 404 from a stop as "the session is not free" - so a wrong mapping is a wrong
 * decision one service away, with nothing in this module to catch it.
 */
class ReplayControllerTest {

	private static final long SESSION = 9094;

	private final Orchestrator orchestrator = mock(Orchestrator.class);
	private final ReplayController controller = new ReplayController(orchestrator);

	@Test
	void answers202ForABroadcastItStarted() {
		when(orchestrator.start(SESSION)).thenReturn(Orchestrator.StartResult.STARTED);
		when(orchestrator.state(anyLong())).thenReturn(new BroadcastState(BroadcastPhase.RUNNING, Instant.now(), null, null, 1, false));

		assertThat(controller.start(SESSION).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
	}

	@Test
	void answers409ForASessionAlreadyOnAir() {
		when(orchestrator.start(SESSION)).thenReturn(Orchestrator.StartResult.ALREADY_RUNNING);
		when(orchestrator.state(anyLong())).thenReturn(new BroadcastState(BroadcastPhase.RUNNING, Instant.now(), null, null, 1, false));

		assertThat(controller.start(SESSION).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
	}

	/** The port is reachable on its own, so it answers for an unknown key itself. */
	@Test
	void answers404ForAKeyTheArchiveDoesNotCarry() {
		when(orchestrator.start(SESSION)).thenReturn(Orchestrator.StartResult.NOT_FOUND);
		when(orchestrator.state(anyLong())).thenReturn(BroadcastState.idle());

		assertThat(controller.start(SESSION).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(controller.start(SESSION).getBody()).isEqualTo(BroadcastState.idle());
	}

	@Test
	void answers200ForAStopThatIsOver() {
		when(orchestrator.stop(SESSION)).thenReturn(Orchestrator.StopResult.STOPPED);
		when(orchestrator.state(anyLong())).thenReturn(new BroadcastState(BroadcastPhase.CANCELLED, Instant.now(), Instant.now(), null, 1, false));

		assertThat(controller.stop(SESSION).getStatusCode()).isEqualTo(HttpStatus.OK);
	}

	@Test
	void answers404ForAStopOfASessionThatWasNotOnAir() {
		when(orchestrator.stop(SESSION)).thenReturn(Orchestrator.StopResult.NOT_RUNNING);
		when(orchestrator.state(anyLong())).thenReturn(BroadcastState.idle());

		assertThat(controller.stop(SESSION).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
	}

	@Test
	void answers504ForAStopThatCouldNotConfirmTheRunIsOver() {
		when(orchestrator.stop(SESSION)).thenReturn(Orchestrator.StopResult.TIMED_OUT);
		when(orchestrator.state(anyLong())).thenReturn(new BroadcastState(BroadcastPhase.RUNNING, Instant.now(), null, null, 1, false));

		assertThat(controller.stop(SESSION).getStatusCode()).isEqualTo(HttpStatus.GATEWAY_TIMEOUT);
	}

	/**
	 * Not 200. The run named in the request is over, but a second one holds the session, and a caller
	 * that read this as success would clear its read-model for a broadcast to fill it - and then be
	 * filled by the run it never started.
	 */
	@Test
	void answers409ForAStopOvertakenByASecondRun() {
		Instant secondRun = Instant.now();
		when(orchestrator.stop(SESSION)).thenReturn(Orchestrator.StopResult.SUPERSEDED);
		when(orchestrator.state(anyLong())).thenReturn(new BroadcastState(BroadcastPhase.RUNNING, secondRun, null, null, 1, false));

		assertThat(controller.stop(SESSION).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
		assertThat(controller.stop(SESSION).getBody().runId()).isEqualTo(secondRun);
	}

	/** The release is a second path, not a fallback inside the stop: only this mapping can trigger it. */
	@Test
	void answers200ForALockItReleased() {
		when(orchestrator.forceRelease(SESSION)).thenReturn(Orchestrator.ReleaseResult.RELEASED);
		when(orchestrator.state(anyLong())).thenReturn(BroadcastState.idle());

		assertThat(controller.release(SESSION).getStatusCode()).isEqualTo(HttpStatus.OK);
	}

	@Test
	void answers404ForAReleaseOfASessionThatHoldsNoLock() {
		when(orchestrator.forceRelease(SESSION)).thenReturn(Orchestrator.ReleaseResult.NOT_RUNNING);
		when(orchestrator.state(anyLong())).thenReturn(BroadcastState.idle());

		assertThat(controller.release(SESSION).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
	}
}

package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastState;
import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import io.github.sever0x.opentelemetry.serving.store.SessionStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The read plane's decisions, which are the ones a viewer feels.
 *
 * <p>Two of them cannot be read off the responses alone, so they are checked with the mocks: that a
 * poll of a session already on air does not trigger a second broadcast, and that a restart clears
 * nothing when the stop was not confirmed. Both failed silently before - an extra broadcast looks
 * like a working one, and a table cleared under a still-running run looks like a slow start.
 */
@WebMvcTest(LeaderboardController.class)
class LeaderboardControllerTest {

	private static final long SESSION = 9094;

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	@Autowired
	MockMvc mockMvc;

	@MockitoBean
	LeaderboardStore store;

	@MockitoBean
	SessionStore sessionStore;

	@MockitoBean
	SessionCatalog sessionCatalog;

	@MockitoBean
	ReplayLauncher replayLauncher;

	@MockitoBean
	LeaderboardStream stream;

	@BeforeEach
	void setUp() {
		when(sessionCatalog.isReplayable(SESSION)).thenReturn(true);
		when(store.snapshot(SESSION)).thenReturn(List.of(
				new EnrichedRow(SESSION, 1, RUN, 1, RUN, "VER", "Max VERSTAPPEN", "Red Bull Racing", "3671C6",
						1, 0, null, null, null, null, null,
						null, null, null, null, null, null, null, null, null, null, null, null)));
	}

	@Test
	void startsTheBroadcastOfASessionNobodyHasPlayed() throws Exception {
		when(replayLauncher.state(SESSION)).thenReturn(Optional.of(idle()));
		when(replayLauncher.trigger(SESSION)).thenReturn(true);

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("starting"))
				.andExpect(jsonPath("$.rows[0].code").value("VER"));

		verify(replayLauncher).trigger(SESSION);
	}

	@Test
	void leaderboardCarriesSessionFeedAndResultsBesideTheRows() throws Exception {
		when(replayLauncher.state(SESSION))
				.thenReturn(Optional.of(new BroadcastState(BroadcastPhase.FINISHED, RUN, RUN.plusSeconds(60), null, 25, false)));
		when(sessionStore.state(SESSION)).thenReturn(Optional.of(StreamTestSupport.state(SESSION, RUN, 4, TrackFlag.CHEQUERED)));
		when(sessionStore.results(SESSION)).thenReturn(Optional.of(StreamTestSupport.results(SESSION, RUN, 1)));
		when(sessionStore.feedSnapshot(SESSION, 100)).thenReturn(List.of(
				StreamTestSupport.feedEvent(SESSION, RUN, "a", RUN.plusSeconds(1)),
				StreamTestSupport.feedEvent(SESSION, RUN, "b", RUN.plusSeconds(2))));

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("finished"))
				.andExpect(jsonPath("$.rows[0].code").value("VER"))
				.andExpect(jsonPath("$.session.trackFlag").value("CHEQUERED"))
				.andExpect(jsonPath("$.feed[1].id").value("b"))
				.andExpect(jsonPath("$.results.classification[0].points").value(25.0));
	}

	/** Until the processor sends them, the body says so with nulls and an empty feed, not missing fields. */
	@Test
	void aSessionWithNoStateYetAnswersNulls() throws Exception {
		when(replayLauncher.state(SESSION)).thenReturn(Optional.of(new BroadcastState(BroadcastPhase.RUNNING, RUN, null, null, 25, false)));

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.session").isEmpty())
				.andExpect(jsonPath("$.feed").isArray())
				.andExpect(jsonPath("$.feed").isEmpty())
				.andExpect(jsonPath("$.results").isEmpty());
	}

	/** The bug the phase replaced an empty read-model to fix: every poll started the run again. */
	@Test
	void doesNotStartASecondBroadcastOfASessionOnAir() throws Exception {
		when(replayLauncher.state(SESSION)).thenReturn(Optional.of(new BroadcastState(BroadcastPhase.RUNNING, RUN, null, null, 25, false)));

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("live"));

		verify(replayLauncher, never()).trigger(anyLong());
	}

	@Test
	void reportsAFinishedBroadcastRatherThanReplayingIt() throws Exception {
		when(replayLauncher.state(SESSION))
				.thenReturn(Optional.of(new BroadcastState(BroadcastPhase.FINISHED, RUN, RUN.plusSeconds(60), null, 25, false)));

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("finished"));

		verify(replayLauncher, never()).trigger(anyLong());
	}

	/**
	 * A lock an operator freed by hand must not be filled by the next poll. The released run still
	 * holds a thread and shares replay's sink, so a broadcast started here would write alongside it -
	 * and the operator asked for a free session, not a new run.
	 */
	@Test
	void doesNotStartABroadcastOfASessionWhoseLockWasReleasedByHand() throws Exception {
		when(replayLauncher.state(SESSION))
				.thenReturn(Optional.of(new BroadcastState(BroadcastPhase.RELEASED, RUN, RUN.plusSeconds(60), null, 25, false)));

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("stopped"));

		verify(replayLauncher, never()).trigger(anyLong());
	}

	/** A replay that cannot be reached must not cost the viewer the rows already in the read-model. */
	@Test
	void servesTheRowsItHasWhenReplayCannotBeReached() throws Exception {
		when(replayLauncher.state(SESSION)).thenReturn(Optional.empty());

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", SESSION))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("unavailable"))
				.andExpect(jsonPath("$.rows[0].code").value("VER"));

		verify(replayLauncher, never()).trigger(anyLong());
	}

	/**
	 * An unknown key must not reach replay: its manifest read throws, the phase becomes FAILED, and
	 * FAILED is not IDLE - so that session would never be offered a start again.
	 */
	@Test
	void refusesToBroadcastAKeyTheArchiveDoesNotCarry() throws Exception {
		when(sessionCatalog.isReplayable(4242L)).thenReturn(false);
		when(replayLauncher.state(4242L)).thenReturn(Optional.of(idle()));

		mockMvc.perform(get("/api/sessions/{key}/leaderboard", 4242L))
				.andExpect(status().isNotFound());

		verify(replayLauncher, never()).trigger(anyLong());
	}

	@Test
	void restartStopsClearsAndStartsInThatOrder() throws Exception {
		when(replayLauncher.stop(SESSION)).thenReturn(true);
		when(replayLauncher.start(SESSION)).thenReturn(true);

		mockMvc.perform(post("/api/sessions/{key}/restart", SESSION))
				.andExpect(status().isAccepted())
				.andExpect(jsonPath("$.status").value("starting"))
				.andExpect(jsonPath("$.rows").isEmpty())
				.andExpect(jsonPath("$.session").isEmpty())
				.andExpect(jsonPath("$.feed").isEmpty())
				.andExpect(jsonPath("$.results").isEmpty());

		var order = org.mockito.Mockito.inOrder(replayLauncher, store);
		order.verify(replayLauncher).stop(SESSION);
		order.verify(store).resetSession(SESSION);
		order.verify(replayLauncher).start(SESSION);
	}

	/** A restart must reach open tabs, not just the row store; {@link LeaderboardStream#onReset} is that path. */
	@Test
	void restartResetsTheStream() throws Exception {
		when(replayLauncher.stop(SESSION)).thenReturn(true);
		when(replayLauncher.start(SESSION)).thenReturn(true);

		mockMvc.perform(post("/api/sessions/{key}/restart", SESSION))
				.andExpect(status().isAccepted());

		var order = org.mockito.Mockito.inOrder(store, stream);
		order.verify(store).resetSession(SESSION);
		order.verify(stream).onReset(SESSION);
	}

	/**
	 * The old run may still be producing, so the table must survive an unconfirmed stop. Clearing it
	 * would leave the viewer watching a broadcast whose first half is missing.
	 */
	@Test
	void clearsNothingWhenTheStopWasNotConfirmed() throws Exception {
		when(replayLauncher.stop(SESSION)).thenReturn(false);

		mockMvc.perform(post("/api/sessions/{key}/restart", SESSION))
				.andExpect(status().isBadGateway())
				.andExpect(jsonPath("$.status").value("unavailable"))
				.andExpect(jsonPath("$.rows[0].code").value("VER"));

		verify(store, never()).resetSession(anyLong());
		verify(replayLauncher, never()).start(anyLong());
	}

	/** The table is already cleared by then and nothing will fill it, so 202 would be a lie. */
	@Test
	void answersBadGatewayWhenTheStartAfterTheStopWasRefused() throws Exception {
		when(replayLauncher.stop(SESSION)).thenReturn(true);
		when(replayLauncher.start(SESSION)).thenReturn(false);

		mockMvc.perform(post("/api/sessions/{key}/restart", SESSION))
				.andExpect(status().isBadGateway())
				.andExpect(jsonPath("$.status").value("unavailable"));

		verify(store).resetSession(SESSION);
	}

	@Test
	void refusesToRestartAKeyTheArchiveDoesNotCarry() throws Exception {
		when(sessionCatalog.isReplayable(4242L)).thenReturn(false);

		mockMvc.perform(post("/api/sessions/{key}/restart", 4242L))
				.andExpect(status().isNotFound());

		verify(replayLauncher, never()).stop(anyLong());
		verify(store, never()).resetSession(anyLong());
	}

	private static BroadcastState idle() {
		return new BroadcastState(BroadcastPhase.IDLE, null, null, null, 0, false);
	}
}

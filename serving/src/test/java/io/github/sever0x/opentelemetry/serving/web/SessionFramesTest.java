package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.LATER_RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.RUN;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.SESSION;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.feedEvent;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.results;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.row;
import static io.github.sever0x.opentelemetry.serving.web.StreamTestSupport.state;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The session state, the feed and the results travel the same fan-out as the rows: one snapshot
 * carries all four parts, and each tick sends what changed since the last one.
 */
class SessionFramesTest extends AbstractStreamTest {

	private static final int FEED_SNAPSHOT_SIZE = 3;

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:10:00Z");

	@Override
	void configure(ServingProperties properties) {
		properties.getStream().setFeedSnapshotSize(FEED_SNAPSHOT_SIZE);
	}

	@Test
	void snapshotCarriesSessionFeedAndResultsTogether() {
		SessionState state = state(SESSION, RUN, 5, TrackFlag.GREEN);
		SessionResults sessionResults = results(SESSION, RUN, 1);
		FeedEvent event = feedEvent(SESSION, RUN, "a", EVENT_TIME);
		store.holds(SESSION, row(SESSION, 1, RUN, 1, 1));
		store.holds(SESSION, state);
		store.holds(SESSION, sessionResults);
		store.holdsFeed(SESSION, List.of(event));

		SseEmitter emitter = stream.subscribe(SESSION);

		assertThat(transport.snapshots(emitter)).hasSize(1);
		SnapshotFrame snapshot = transport.snapshots(emitter).get(0);
		assertThat(snapshot.rows()).hasSize(1);
		assertThat(snapshot.session()).isEqualTo(state);
		assertThat(snapshot.feed()).containsExactly(event);
		assertThat(snapshot.results()).isEqualTo(sessionResults);
	}

	@Test
	void sessionFrameSentOnlyWhenStateVersionGrew() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		stream.onSessionApplied(state(SESSION, RUN, 2, TrackFlag.GREEN));
		stream.onSessionApplied(state(SESSION, RUN, 3, TrackFlag.YELLOW));
		stream.tick();

		assertThat(transport.sessionFrames(emitter)).hasSize(1);
		assertThat(transport.sessionFrames(emitter).get(0).state().version()).isEqualTo(3);

		// A state older than the one already sent reaches no viewer, and a quiet tick sends nothing.
		transport.clear();
		stream.onSessionApplied(state(SESSION, RUN, 2, TrackFlag.RED));
		stream.tick();
		stream.tick();

		assertThat(transport.sessionFrames(emitter)).isEmpty();

		stream.onSessionApplied(state(SESSION, RUN, 4, TrackFlag.RED));
		stream.tick();

		assertThat(transport.sessionFrames(emitter)).singleElement()
				.extracting(frame -> frame.state().trackFlag()).isEqualTo(TrackFlag.RED);
	}

	@Test
	void feedFrameCarriesEventsSinceLastTick() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		FeedEvent later = feedEvent(SESSION, RUN, "b", EVENT_TIME.plusSeconds(5));
		FeedEvent earlier = feedEvent(SESSION, RUN, "a", EVENT_TIME);
		stream.onFeedApplied(later);
		stream.onFeedApplied(earlier);
		stream.onFeedApplied(earlier);
		stream.tick();

		assertThat(transport.feedFrames(emitter)).hasSize(1);
		FeedFrame frame = transport.feedFrames(emitter).get(0);
		assertThat(frame.events()).containsExactly(earlier, later);
		assertThat(frame.runId()).isEqualTo(RUN);

		transport.clear();
		FeedEvent next = feedEvent(SESSION, RUN, "c", EVENT_TIME.plusSeconds(9));
		stream.onFeedApplied(next);
		stream.tick();

		assertThat(transport.feedFrames(emitter)).singleElement()
				.extracting(FeedFrame::events).isEqualTo(List.of(next));
	}

	@Test
	void resultsFrameSentOnlyWhenResultsExist() {
		store.holds(SESSION, state(SESSION, RUN, 5, TrackFlag.GREEN));
		SseEmitter emitter = stream.subscribe(SESSION);

		assertThat(transport.snapshots(emitter).get(0).results()).isNull();

		stream.onSessionApplied(state(SESSION, RUN, 6, TrackFlag.CHEQUERED));
		stream.tick();

		assertThat(transport.resultsFrames(emitter)).isEmpty();

		SessionResults sessionResults = results(SESSION, RUN, 1);
		stream.onResultsApplied(sessionResults);
		stream.tick();

		assertThat(transport.resultsFrames(emitter)).singleElement()
				.extracting(ResultsFrame::results).isEqualTo(sessionResults);
	}

	@Test
	void feedSnapshotIsCappedAtTheConfiguredSize() {
		List<FeedEvent> feed = new ArrayList<>();
		for (int i = 0; i < 5; i++) {
			feed.add(feedEvent(SESSION, RUN, "e" + i, EVENT_TIME.plusSeconds(i)));
		}
		store.holdsFeed(SESSION, feed);

		SseEmitter emitter = stream.subscribe(SESSION);

		assertThat(store.feedLimits).containsOnly(FEED_SNAPSHOT_SIZE);
		assertThat(transport.snapshots(emitter).get(0).feed())
				.extracting(FeedEvent::id).containsExactly("e2", "e3", "e4");
	}

	@Test
	void snapshotRunIdIsTheRunMarkerEvenWithNoRows() {
		store.marks(SESSION, LATER_RUN);

		SseEmitter emitter = stream.subscribe(SESSION);

		assertThat(transport.snapshots(emitter).get(0).rows()).isEmpty();
		assertThat(transport.snapshots(emitter).get(0).runId()).isEqualTo(LATER_RUN);
	}

	@Test
	void snapshotRunIdIsTheRunMarkerNotTheNewestRow() {
		store.holds(SESSION, row(SESSION, 1, RUN, 1, 1));
		// The first record of a newer run has wiped the rows and raised the marker; its own row is
		// not in yet.
		store.marks(SESSION, LATER_RUN);

		SseEmitter emitter = stream.subscribe(SESSION);

		assertThat(transport.snapshots(emitter).get(0).runId()).isEqualTo(LATER_RUN);
	}

	@Test
	void viewerOfAFinishedSessionGetsThePlayheadRightAfterItsSnapshot() {
		Instant playhead = Instant.parse("2023-05-28T14:57:10.585Z");
		launcher.reports(BroadcastPhase.FINISHED, playhead);

		SseEmitter emitter = stream.subscribe(SESSION);

		List<Object> payloads = transport.payloads(emitter);
		assertThat(payloads).hasSize(2);
		assertThat(payloads.get(0)).isInstanceOf(SnapshotFrame.class);
		assertThat(payloads.get(1)).isInstanceOfSatisfying(StatusFrame.class, status -> {
			assertThat(status.status()).isEqualTo(BroadcastStatus.FINISHED);
			assertThat(status.playhead()).isEqualTo(playhead);
			assertThat(status.speed()).isEqualTo(25);
			assertThat(status.seq()).isEqualTo(1);
		});
	}

	@Test
	void sessionFeedAndResultsAppliedBeforeTheSnapshotFollowIt() {
		SessionState state = state(SESSION, RUN, 2, TrackFlag.GREEN);
		FeedEvent event = feedEvent(SESSION, RUN, "a", EVENT_TIME);
		SessionResults sessionResults = results(SESSION, RUN, 1);
		hook.after = () -> {
			stream.onSessionApplied(state);
			stream.onFeedApplied(event);
			stream.onResultsApplied(sessionResults);
			stream.tick();
		};

		SseEmitter emitter = stream.subscribe(SESSION);

		// The tick found the viewer not ready, so it kept all three in the viewer's backlog: nothing
		// goes out before the snapshot, and everything goes out right after it.
		List<Object> payloads = transport.payloads(emitter);
		assertThat(payloads.get(0)).isInstanceOf(SnapshotFrame.class);
		assertThat(transport.sessionFrames(emitter)).singleElement().extracting(SessionFrame::state).isEqualTo(state);
		assertThat(transport.feedFrames(emitter)).singleElement().extracting(FeedFrame::events).isEqualTo(List.of(event));
		assertThat(transport.resultsFrames(emitter)).singleElement().extracting(ResultsFrame::results)
				.isEqualTo(sessionResults);
	}

	@Test
	void everyFrameOfAConnectionCarriesTheNextSeq() {
		SseEmitter emitter = stream.subscribe(SESSION);

		stream.onApplied(row(SESSION, 1, RUN, 1, 1));
		stream.onSessionApplied(state(SESSION, RUN, 1, TrackFlag.GREEN));
		stream.onFeedApplied(feedEvent(SESSION, RUN, "a", EVENT_TIME));
		stream.onResultsApplied(results(SESSION, RUN, 1));
		stream.tick();

		List<Long> seqs = transport.payloads(emitter).stream()
				.map(payload -> switch (payload) {
					case SnapshotFrame snapshot -> snapshot.seq();
					case DeltaFrame delta -> delta.seq();
					case SessionFrame session -> session.seq();
					case FeedFrame feed -> feed.seq();
					case ResultsFrame result -> result.seq();
					case StatusFrame status -> status.seq();
					default -> -1L;
				})
				.toList();

		assertThat(seqs).containsExactly(0L, 1L, 2L, 3L, 4L);
	}
}

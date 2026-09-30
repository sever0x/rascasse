package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import io.github.sever0x.opentelemetry.serving.messaging.EnrichedListener;
import io.github.sever0x.opentelemetry.serving.messaging.SessionListener;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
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
 * The first record of a new run can come from any of the four listeners, and a restart can come at
 * any time. Either way every viewer gets one snapshot of all four parts, so the screen never shows
 * the rows of one run beside the feed or the results of another.
 */
class CompositeSnapshotTest extends AbstractStreamTest {

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:10:00Z");

	@Test
	void newRunFromFeedListenerSendsAFullSnapshotIncludingRows() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		FeedEvent first = feedEvent(SESSION, LATER_RUN, "a", EVENT_TIME);
		store.holds(SESSION, row(SESSION, 1, LATER_RUN, 1, 1));
		store.holds(SESSION, state(SESSION, LATER_RUN, 1, TrackFlag.GREEN));
		store.holdsFeed(SESSION, List.of(first));
		store.answers(ApplyResult.NEW_RUN);
		new SessionListener(store, stream).onFeedEvent(first);

		assertThat(transport.feedFrames(emitter)).isEmpty();
		assertThat(transport.snapshots(emitter)).singleElement().satisfies(snapshot -> {
			assertThat(snapshot.runId()).isEqualTo(LATER_RUN);
			assertThat(snapshot.rows()).hasSize(1);
			assertThat(snapshot.session()).isNotNull();
			assertThat(snapshot.feed()).containsExactly(first);
		});
	}

	@Test
	void newRunFromStateOrResultsListenerSendsAFullSnapshot() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();

		store.holds(SESSION, row(SESSION, 1, LATER_RUN, 1, 1));
		store.answers(ApplyResult.NEW_RUN);
		SessionListener listener = new SessionListener(store, stream);
		listener.onState(state(SESSION, LATER_RUN, 1, TrackFlag.GREEN));
		listener.onResults(results(SESSION, LATER_RUN, 1));

		assertThat(transport.snapshots(emitter)).hasSize(2)
				.allSatisfy(snapshot -> assertThat(snapshot.rows()).hasSize(1));
		assertThat(transport.sessionFrames(emitter)).isEmpty();
		assertThat(transport.resultsFrames(emitter)).isEmpty();
	}

	@Test
	void newRunFromRowListenerClearsFeedAndResults() {
		SseEmitter emitter = stream.subscribe(SESSION);
		stream.onFeedApplied(feedEvent(SESSION, RUN, "old", EVENT_TIME));
		stream.onResultsApplied(results(SESSION, RUN, 1));
		stream.onSessionApplied(state(SESSION, RUN, 9, TrackFlag.CHEQUERED));
		transport.clear();

		// The store wiped the old run's feed, state and results with the first row of the new one.
		store.holds(SESSION, row(SESSION, 1, LATER_RUN, 1, 1));
		store.answers(ApplyResult.NEW_RUN);
		new EnrichedListener(store, stream).onEnrichedRow(row(SESSION, 1, LATER_RUN, 1, 1));
		stream.tick();

		assertThat(transport.snapshots(emitter)).singleElement().satisfies(snapshot -> {
			assertThat(snapshot.runId()).isEqualTo(LATER_RUN);
			assertThat(snapshot.feed()).isEmpty();
			assertThat(snapshot.session()).isNull();
			assertThat(snapshot.results()).isNull();
		});
		// What the old run left in the buffer goes with it.
		assertThat(transport.feedFrames(emitter)).isEmpty();
		assertThat(transport.sessionFrames(emitter)).isEmpty();
		assertThat(transport.resultsFrames(emitter)).isEmpty();
	}

	@Test
	void restartSendsAnEmptyCompositeSnapshot() {
		store.holds(SESSION, row(SESSION, 1, RUN, 1, 1));
		store.holds(SESSION, state(SESSION, RUN, 9, TrackFlag.CHEQUERED));
		store.holds(SESSION, results(SESSION, RUN, 1));
		store.holdsFeed(SESSION, List.of(feedEvent(SESSION, RUN, "a", EVENT_TIME)));
		SseEmitter first = stream.subscribe(SESSION);
		SseEmitter second = stream.subscribe(SESSION);
		stream.onFeedApplied(feedEvent(SESSION, RUN, "b", EVENT_TIME.plusSeconds(1)));
		stream.onResultsApplied(results(SESSION, RUN, 2));
		transport.clear();

		store.resetSession(SESSION);
		stream.onReset(SESSION);
		stream.tick();

		for (SseEmitter emitter : List.of(first, second)) {
			assertThat(transport.snapshots(emitter)).singleElement().satisfies(snapshot -> {
				assertThat(snapshot.status()).isEqualTo(BroadcastStatus.STARTING);
				assertThat(snapshot.rows()).isEmpty();
				assertThat(snapshot.session()).isNull();
				assertThat(snapshot.feed()).isEmpty();
				assertThat(snapshot.results()).isNull();
				// The reset raised the marker past the old run, so a late frame of that run is older
				// than this snapshot and the client drops it.
				assertThat(snapshot.runId()).isEqualTo(RUN.plusMillis(1));
			});
			assertThat(transport.feedFrames(emitter)).isEmpty();
			assertThat(transport.resultsFrames(emitter)).isEmpty();
		}
	}

	@Test
	void appliedRecordsGoToTheBufferAndRefusedOnesNowhere() {
		SseEmitter emitter = stream.subscribe(SESSION);
		transport.clear();
		SessionListener listener = new SessionListener(store, stream);

		store.answers(ApplyResult.REFUSED);
		listener.onState(state(SESSION, RUN, 1, TrackFlag.GREEN));
		listener.onFeedEvent(feedEvent(SESSION, RUN, "a", EVENT_TIME));
		listener.onResults(results(SESSION, RUN, 1));
		stream.tick();

		assertThat(transport.payloads(emitter)).isEmpty();

		store.answers(ApplyResult.APPLIED);
		listener.onState(state(SESSION, RUN, 2, TrackFlag.GREEN));
		listener.onFeedEvent(feedEvent(SESSION, RUN, "b", EVENT_TIME));
		listener.onResults(results(SESSION, RUN, 2));
		stream.tick();

		assertThat(transport.sessionFrames(emitter)).hasSize(1);
		assertThat(transport.feedFrames(emitter)).hasSize(1);
		assertThat(transport.resultsFrames(emitter)).hasSize(1);
		assertThat(transport.snapshots(emitter)).isEmpty();
	}
}

package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import io.github.sever0x.opentelemetry.serving.web.LeaderboardStream;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * The listener passes the row it read to the store, unchanged, and routes the store's answer into
 * the live stream: a row the store wrote reaches subscribers, a run change resets them, a refused
 * row goes nowhere.
 */
class EnrichedListenerTest {

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	@Test
	void passesTheRowToTheStoreUnchanged() {
		RecordingStore store = new RecordingStore(ApplyResult.APPLIED);
		LeaderboardStream stream = Mockito.mock(LeaderboardStream.class);
		EnrichedRow row = row();

		new EnrichedListener(store, stream).onEnrichedRow(row);

		assertThat(store.applied).containsExactly(row);
	}

	@Test
	void appliedGoesToTheBuffer() {
		RecordingStore store = new RecordingStore(ApplyResult.APPLIED);
		LeaderboardStream stream = Mockito.mock(LeaderboardStream.class);
		EnrichedRow row = row();

		new EnrichedListener(store, stream).onEnrichedRow(row);

		verify(stream).onApplied(row);
		verify(stream, never()).onNewRun(Mockito.anyLong());
	}

	@Test
	void newRunGoesToOnNewRun() {
		RecordingStore store = new RecordingStore(ApplyResult.NEW_RUN);
		LeaderboardStream stream = Mockito.mock(LeaderboardStream.class);
		EnrichedRow row = row();

		new EnrichedListener(store, stream).onEnrichedRow(row);

		verify(stream).onNewRun(row.sessionKey());
		verify(stream, never()).onApplied(Mockito.any());
	}

	@Test
	void refusedGoesNowhere() {
		RecordingStore store = new RecordingStore(ApplyResult.REFUSED);
		LeaderboardStream stream = Mockito.mock(LeaderboardStream.class);
		EnrichedRow row = row();

		new EnrichedListener(store, stream).onEnrichedRow(row);

		verify(stream, never()).onApplied(Mockito.any());
		verify(stream, never()).onNewRun(Mockito.anyLong());
	}

	private static EnrichedRow row() {
		return new EnrichedRow(9094, 1, RUN, 1, RUN,
				"VER", "Max Verstappen", "Red Bull Racing", "#3671C6", 1, 0, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);
	}

	private static final class RecordingStore implements LeaderboardStore {

		private final ApplyResult result;

		private RecordingStore(ApplyResult result) {
			this.result = result;
		}

		private final List<EnrichedRow> applied = new ArrayList<>();

		@Override
		public ApplyResult apply(EnrichedRow row) {
			applied.add(row);
			return result;
		}

		@Override
		public List<EnrichedRow> snapshot(long sessionKey) {
			return List.of();
		}

		@Override
		public void resetSession(long sessionKey) {
		}
	}
}

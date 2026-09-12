package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The listener passes the row it read to the store, unchanged. */
class EnrichedListenerTest {

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	@Test
	void passesTheRowToTheStoreUnchanged() {
		RecordingStore store = new RecordingStore();
		EnrichedRow row = new EnrichedRow(9094, 1, RUN, 1, RUN,
				"VER", "Max Verstappen", "Red Bull Racing", "#3671C6", 1, 0, null, null, null, null, null);

		new EnrichedListener(store).onEnrichedRow(row);

		assertThat(store.applied).containsExactly(row);
	}

	private static final class RecordingStore implements LeaderboardStore {

		private final List<EnrichedRow> applied = new ArrayList<>();

		@Override
		public ApplyResult apply(EnrichedRow row) {
			applied.add(row);
			return ApplyResult.APPLIED;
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

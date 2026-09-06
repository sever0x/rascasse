package io.github.sever0x.opentelemetry.replay.merge;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class KWayMergerTest {

	@Mock
	JsonNode jsonNode;

	static final long SESSION_KEY = 1;

	static final Instant RUN_ID = Instant.parse("2026-09-06T09:00:00Z");

	@Test
	void shouldReturnFalseWhenSourcesEmpty() {
		KWayMerger merger = new KWayMerger(new ArrayList<>());
		assertFalse(merger.hasNext());
	}

	@Test
	void shouldReturnNPEWhenSourcesIsNull() {
		assertThrows(NullPointerException.class, () -> new KWayMerger(null));
	}

	@Nested
	class WithThreeSources {

		List<MergeSource> sources;

		@BeforeEach
		void setUp() {
			sources = getMergeSources();

			Instant time0 = Instant.parse("2026-01-01T10:15:30.49Z"); // 3rd
			Instant time1 = Instant.parse("2026-01-01T10:15:29.15Z"); // 1st
			Instant time2 = Instant.parse("2026-01-01T10:15:30.00Z"); // 2nd

			RawEvent event0 = RawEvent.of(SESSION_KEY, RUN_ID, StreamType.TEAM_RADIO, time0, jsonNode);
			RawEvent event1 = RawEvent.of(SESSION_KEY, RUN_ID, StreamType.CAR_DATA, time1, jsonNode);
			RawEvent event2 = RawEvent.of(SESSION_KEY, RUN_ID, StreamType.LAPS, time2, jsonNode);

			lenient().when(sources.get(0).next()).thenReturn(event0);
			when(sources.get(0).hasNext()).thenReturn(true);
			when(sources.get(0).peekTime()).thenReturn(time0);
			lenient().when(sources.get(1).next()).thenReturn(event1);
			when(sources.get(1).hasNext()).thenReturn(true);
			when(sources.get(1).peekTime()).thenReturn(time1);
			lenient().when(sources.get(2).next()).thenReturn(event2);
			when(sources.get(2).hasNext()).thenReturn(true);
			when(sources.get(2).peekTime()).thenReturn(time2);
		}

		@Test
		void shouldReturnEarliestEvent() {
			KWayMerger merger = new KWayMerger(sources);
			assertTrue(merger.hasNext());
			Instant expected = Instant.parse("2026-01-01T10:15:29.15Z");
			Instant actual = merger.next().eventTime();
			assertEquals(expected, actual);
		}

		private List<MergeSource> getMergeSources() {
			List<MergeSource> sources = new ArrayList<>();
			for (int i = 0; i < 3; i++) {
				sources.add(mock(MergeSource.class));
			}
			return sources;
		}
	}
}
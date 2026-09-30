package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.session.SessionFixtures.Fold;
import org.apache.kafka.common.serialization.Serde;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code session-state} changelog holds two kinds of value under one serde: the session's facts
 * under {@code "<s>"} and a driver's lap history under {@code "<s>:<d>"}. Whatever a restart reads
 * back must equal what was written, or the restored session differs from the one on air.
 */
class SessionStoreValueSerdeTest {

	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");

	@Test
	void sessionFactsAndLapHistoryRoundTripThroughTheStoreSerde() {
		Fold fold = SessionFixtures.fold(9090, true);
		Serde<SessionStoreValue> serde = ProcessorSerdes.sessionStoreValue();

		SessionStoreValue session = SessionStoreValue.session(RUN)
				.folded(fold.facts(), Instant.parse("2023-05-27T15:11:00.121Z"))
				.withWeatherAt(Instant.parse("2023-05-27T15:10:00Z"))
				.withControlAt(Instant.parse("2023-05-27T15:11:00.121Z"));
		SessionStoreValue history = SessionStoreValue.history(RUN, fold.histories().get(11));

		assertThat(serde.deserializer().deserialize("changelog", serde.serializer().serialize("changelog", session))).isEqualTo(session);
		assertThat(serde.deserializer().deserialize("changelog", serde.serializer().serialize("changelog", history))).isEqualTo(history);
		assertThat(history.history().laps()).isNotEmpty();
		assertThat(session.facts().windows()).containsKeys(1, 2, 3);
		assertThat(session.version()).isEqualTo(1);
	}
}

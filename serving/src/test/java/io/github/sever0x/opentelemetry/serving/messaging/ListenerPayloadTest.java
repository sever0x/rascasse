package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.serving.store.DriverIdentity;
import io.github.sever0x.opentelemetry.serving.store.DriverPosition;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardRow;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the two listeners pull out of an untouched OpenF1 record, and what they refuse.
 *
 * <p>Refusing matters more than reading here. A record the store cannot key is retried by the
 * container until it succeeds, so a listener that lets one through blocks its partition rather than
 * dropping a row - which is the trade {@code KafkaErrorHandlerConfig} takes on purpose. Every field
 * the store cannot be given as null has to be checked before the call, not after.
 */
class ListenerPayloadTest {

	private static final long SESSION = 9094;

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:00:00Z");

	private final JsonMapper mapper = JsonMapper.builder().build();
	private final RecordingStore store = new RecordingStore();

	@Test
	void readsAPositionOffTheEnvelopeAndThePayload() {
		new PositionListener(store).onPosition(position("""
				{"driver_number":1,"position":3,"date":"2023-05-28T13:00:00Z"}"""));

		assertThat(store.positions).singleElement()
				.isEqualTo(new DriverPosition(SESSION, 1, 3, EVENT_TIME, RUN));
	}

	/** `position` is DRIVER-keyed, so the number rides in the envelope; the place is in the payload. */
	@Test
	void skipsAPositionRecordThatCannotBeKeyed() {
		PositionListener listener = new PositionListener(store);

		listener.onPosition(new RawEvent(SESSION, RUN, null, StreamType.POSITION.id(), EVENT_TIME,
				mapper.readTree("""
						{"position":3}""")));
		listener.onPosition(position("""
				{"driver_number":1}"""));

		assertThat(store.positions).isEmpty();
	}

	/**
	 * `drivers` is SESSION-keyed, so the envelope's driver number is null by construction and the
	 * number has to come out of the payload - the one field the roster row cannot be built without.
	 */
	@Test
	void readsARosterEntryOutOfTheSessionKeyedPayload() {
		new DriversListener(store).onDriver(drivers("""
				{"driver_number":1,"name_acronym":"VER","full_name":"Max VERSTAPPEN",
				 "team_name":"Red Bull Racing","team_colour":"3671C6"}"""));

		assertThat(store.identities).singleElement()
				.isEqualTo(new DriverIdentity(SESSION, 1, "VER", "Max VERSTAPPEN", "Red Bull Racing", "3671C6"));
	}

	@Test
	void skipsARosterEntryWithoutADriverNumber() {
		new DriversListener(store).onDriver(drivers("""
				{"name_acronym":"VER"}"""));

		assertThat(store.identities).isEmpty();
	}

	/**
	 * OpenF1 omits and nulls fields freely, and the roster is the display side: a missing team colour
	 * costs a grey square, not a dropped driver.
	 */
	@Test
	void acceptsARosterEntryWithFieldsOpenF1LeftOut() {
		new DriversListener(store).onDriver(drivers("""
				{"driver_number":1,"name_acronym":"VER","team_colour":null}"""));

		assertThat(store.identities).singleElement()
				.isEqualTo(new DriverIdentity(SESSION, 1, "VER", null, null, null));
	}

	/**
	 * A field of the wrong shape must be skipped, not raised on. Jackson 3 refuses to coerce, and the
	 * container retries a failed record until it succeeds - so one unreadable payload would hold its
	 * partition for good, and no later broadcast would ever get past it.
	 */
	@Test
	void skipsRecordsWithFieldsOfTheWrongShapeInsteadOfRaising() {
		new PositionListener(store).onPosition(position("""
				{"driver_number":1,"position":"P3"}"""));
		new DriversListener(store).onDriver(drivers("""
				{"driver_number":1,"name_acronym":{"nested":"object"}}"""));

		assertThat(store.positions).isEmpty();
		assertThat(store.identities).singleElement()
				.extracting(DriverIdentity::code).isNull();
	}

	/** A position with no time cannot be stored, and the store would raise on it rather than skip. */
	@Test
	void skipsAPositionWithNoEventTime() {
		new PositionListener(store).onPosition(new RawEvent(SESSION, RUN, 1, StreamType.POSITION.id(), null,
				mapper.readTree("""
						{"driver_number":1,"position":3}""")));

		assertThat(store.positions).isEmpty();
	}

	private RawEvent position(String payload) {
		JsonNode node = mapper.readTree(payload);
		return RawEvent.of(SESSION, RUN, StreamType.POSITION, EVENT_TIME, node);
	}

	private RawEvent drivers(String payload) {
		return RawEvent.of(SESSION, RUN, StreamType.DRIVERS, EVENT_TIME, mapper.readTree(payload));
	}

	private static final class RecordingStore implements LeaderboardStore {

		private final List<DriverPosition> positions = new ArrayList<>();
		private final List<DriverIdentity> identities = new ArrayList<>();

		@Override
		public void upsertPosition(DriverPosition position) {
			positions.add(position);
		}

		@Override
		public void upsertIdentity(DriverIdentity identity) {
			identities.add(identity);
		}

		@Override
		public List<LeaderboardRow> snapshot(long sessionKey) {
			return List.of();
		}

		@Override
		public void resetSession(long sessionKey) {
		}
	}
}

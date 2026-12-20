package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.session.ParsedControl;
import io.github.sever0x.opentelemetry.processor.session.RaceControlParser;
import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;

/**
 * Turns one record of {@code race_control}, {@code overtakes}, {@code team_radio} or {@code stints}
 * into one {@link FeedEvent} on {@code session.feed}, keyed by the session. It holds no state: an
 * event never changes after it appears.
 *
 * <p>Each source gets its own node and its own sink; nothing is merged, so each stays in the
 * subtopology it already belongs to. A {@code stints} record becomes a pit stop only from the second
 * stint on, placed on the lap the driver came in on: the one before the first lap on the new tyre. A stint
 * that replay marks as no pit stop ({@link RawEvent#stintPitStop()} {@code false}) gives none: OpenF1 split
 * it where no car went through the pit lane. Its {@code lap_end} - the lap the driver will pit on next - is
 * not read.
 *
 * <p>The id is {@link FeedEvent#idOf} of the raw record, written to JSON by one mapper, so a record the
 * processor reads twice gives the same id and the same event. A record this build cannot read is
 * logged and dropped rather than thrown: an exception in a node stops the stream thread.
 */
public final class FeedMapper {

	private static final Logger LOG = LoggerFactory.getLogger(FeedMapper.class);

	/** Writes the payload the id is taken over. One instance, so one record always gives one text. */
	private static final JsonMapper PAYLOAD_WRITER = JsonMapper.builder().build();

	private static final List<StreamType> SOURCES = List.of(StreamType.RACE_CONTROL, StreamType.OVERTAKES,
			StreamType.TEAM_RADIO, StreamType.STINTS);

	private FeedMapper() {
	}

	static void define(RawSources sources) {
		Produced<String, FeedEvent> produced = Produced.with(Serdes.String(), ProcessorSerdes.feedEvent());
		for (StreamType type : SOURCES) {
			sources.stream(type)
					.flatMap((key, event) -> {
						FeedEvent feedEvent = map(event);
						return feedEvent == null ? List.<KeyValue<String, FeedEvent>>of()
								: List.of(KeyValue.pair(String.valueOf(feedEvent.sessionKey()), feedEvent));
					})
					.to(Topics.SESSION_FEED, produced);
		}
	}

	/** The feed event of {@code event}, or {@code null} for a record that is none or cannot be read. */
	@Nullable
	public static FeedEvent map(RawEvent event) {
		if (event.eventTime() == null || event.payload() == null) {
			LOG.warn("{} record for session {} carries no time or no payload, dropped", event.type(), event.sessionKey());
			return null;
		}
		try {
			return switch (event.type()) {
				case "race_control" -> raceControl(event);
				case "overtakes" -> overtake(event);
				case "team_radio" -> teamRadio(event);
				case "stints" -> pitStop(event);
				default -> null;
			};
		} catch (RuntimeException e) {
			LOG.warn("{} record for session {} could not be read, dropped", event.type(), event.sessionKey(), e);
			return null;
		}
	}

	private static FeedEvent raceControl(RawEvent event) {
		ParsedControl control = RaceControlParser.parse(event.payload());
		return new FeedEvent(event.sessionKey(), event.runId(), id(event), event.eventTime(), control.kind(),
				control.lapNumber(), control.driverNumbers(), control.message(), control.flag(), control.sector(),
				null, null, null, null);
	}

	private static FeedEvent overtake(RawEvent event) {
		JsonNode payload = event.payload();
		List<Integer> drivers = new ArrayList<>(2);
		addIfPresent(drivers, Payloads.intField(payload, "overtaking_driver_number"));
		addIfPresent(drivers, Payloads.intField(payload, "overtaken_driver_number"));
		return new FeedEvent(event.sessionKey(), event.runId(), id(event), event.eventTime(), FeedKind.OVERTAKE,
				null, drivers, null, null, null, Payloads.intField(payload, "position"), null, null, null);
	}

	private static FeedEvent teamRadio(RawEvent event) {
		return new FeedEvent(event.sessionKey(), event.runId(), id(event), event.eventTime(), FeedKind.TEAM_RADIO,
				null, driverOf(event), null, null, null, null, Payloads.stringField(event.payload(), "recording_url"), null, null);
	}

	@Nullable
	private static FeedEvent pitStop(RawEvent event) {
		JsonNode payload = event.payload();
		Integer stintNumber = Payloads.intField(payload, "stint_number");
		if (stintNumber == null) {
			LOG.warn("stints record for session {} carries no stint number this build can read, dropped", event.sessionKey());
			return null;
		}
		if (stintNumber <= 1 || Boolean.FALSE.equals(event.stintPitStop())) {
			return null;
		}
		return new FeedEvent(event.sessionKey(), event.runId(), id(event), event.eventTime(), FeedKind.PIT_STOP,
				inLap(event.stintFirstLap()), driverOf(event), null, null, null, null, null,
				Payloads.stringField(payload, "compound"), Payloads.intField(payload, "tyre_age_at_start"));
	}

	/** The lap before the first one on the new tyre. A first lap of 1 has none before it and stands for itself. */
	@Nullable
	private static Integer inLap(@Nullable Integer stintFirstLap) {
		return stintFirstLap == null ? null : Math.max(1, stintFirstLap - 1);
	}

	/** The driver of a driver-keyed record: the envelope's, else the payload's; empty when neither reads. */
	private static List<Integer> driverOf(RawEvent event) {
		Integer driver = event.driverNumber() != null ? event.driverNumber() : Payloads.driverNumber(event);
		return driver == null ? List.of() : List.of(driver);
	}

	private static void addIfPresent(List<Integer> drivers, @Nullable Integer driver) {
		if (driver != null) {
			drivers.add(driver);
		}
	}

	private static String id(RawEvent event) {
		return FeedEvent.idOf(event.type(), event.eventTime(), PAYLOAD_WRITER.writeValueAsString(event.payload()));
	}
}

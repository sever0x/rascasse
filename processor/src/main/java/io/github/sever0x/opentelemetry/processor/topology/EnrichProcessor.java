package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.state.DriverKey;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.Locale;
import java.util.Objects;

/**
 * Merges {@code position} and {@code drivers} into the {@code driver-state} store and forwards a row
 * on {@code leaderboard.enriched}'s key shape, {@code "<sessionKey>:<driverNumber>"}, for every record
 * that changed one.
 *
 * <p>A record is handled in a fixed order: which run it belongs to (older is dropped, newer resets the
 * key's state), then whether it is newer than the last record of its own type applied to that key
 * (older or equal is dropped), then whether applying it actually changes a tracked field. A record that
 * fails either of the first two checks, or passes both but changes nothing, still re-forwards the row
 * already held for that key - unchanged, same version - so a row lost between the changelog and the
 * topic recovers on the next record for that driver instead of staying stale forever. A row is
 * forwarded only once a record has actually been applied at least once ({@code version > 0}); nothing
 * is forwarded for a key still on its very first, no-op record.
 *
 * <p>Nothing here throws on a record that deserialized but carries a field this build cannot read: an
 * exception in a processing node is handled by {@code processing.exception.handler}, whose default
 * kills the stream thread and stops the broadcast. An unknown stream id, a missing driver number and
 * an unreadable position are logged and dropped instead - see {@link Payloads}.
 */
public class EnrichProcessor implements Processor<String, RawEvent, String, EnrichedRow> {

	/** Name of the {@code driver-state} store this processor is wired to in {@code LeaderboardTopology}. */
	public static final String STORE_NAME = "driver-state";

	private static final Logger LOG = LoggerFactory.getLogger(EnrichProcessor.class);

	private KeyValueStore<String, DriverState> store;
	private ProcessorContext<String, EnrichedRow> context;

	@Override
	public void init(ProcessorContext<String, EnrichedRow> context) {
		this.context = context;
		this.store = context.getStateStore(STORE_NAME);
	}

	@Override
	public void process(Record<String, RawEvent> record) {
		RawEvent event = record.value();
		StreamType type = streamType(event);
		if (type == null) {
			return;
		}
		Integer driverNumber = driverNumber(type, event);
		if (driverNumber == null) {
			LOG.warn("{} record for session {} carries no driver number this build can read, dropped",
					event.type(), event.sessionKey());
			return;
		}

		DriverKey key = new DriverKey(event.sessionKey(), driverNumber);
		String storeKey = key.format();
		DriverState state = store.get(storeKey);

		if (state == null || event.runId().isAfter(state.runId())) {
			state = DriverState.initial(event.runId());
		} else if (event.runId().isBefore(state.runId())) {
			LOG.warn("{} record for {} belongs to a run older than the one applied there, dropped", type.id(), storeKey);
			return;
		}

		DriverState updated = apply(type, state, event);
		// Only a real change is written back. The store has no cache, so every put is also a changelog
		// record, and a stream like intervals delivers tens of thousands of records per race.
		if (updated != state) {
			store.put(storeKey, updated);
		}

		if (updated.version() > 0) {
			context.forward(record.withKey(storeKey).withValue(updated.toRow(key)));
		}
	}

	/** The stream this record belongs to, or {@code null} for an id no build knows. */
	@Nullable
	private static StreamType streamType(RawEvent event) {
		try {
			return StreamType.byId(event.type());
		} catch (IllegalArgumentException e) {
			LOG.warn("Record for session {} carries the unknown stream id {}, dropped", event.sessionKey(), event.type());
			return null;
		}
	}

	private DriverState apply(StreamType type, DriverState state, RawEvent event) {
		return switch (type) {
			case DRIVERS -> applyRoster(state, event);
			case POSITION -> applyPosition(state, event);
			case INTERVALS -> applyIntervals(state, event);
			case LAPS -> applyLaps(state, event);
			case STINTS -> applyStints(state, event);
			default -> {
				LOG.warn("{} is not read by this processor, dropped", type.id());
				yield state;
			}
		};
	}

	private DriverState applyRoster(DriverState state, RawEvent event) {
		JsonNode payload = event.payload();
		String code = Payloads.stringField(payload, "name_acronym");
		String fullName = Payloads.stringField(payload, "full_name");
		String teamName = Payloads.stringField(payload, "team_name");
		String teamColour = Payloads.stringField(payload, "team_colour");

		if (Objects.equals(state.code(), code) && Objects.equals(state.fullName(), fullName)
				&& Objects.equals(state.teamName(), teamName) && Objects.equals(state.teamColour(), teamColour)) {
			return state;
		}

		return state.toBuilder()
				.changedAt(event.eventTime())
				.code(code)
				.fullName(fullName)
				.teamName(teamName)
				.teamColour(teamColour)
				.build();
	}

	private DriverState applyPosition(DriverState state, RawEvent event) {
		// The watermark: a position record no newer than the last one applied is a duplicate or a
		// straggler from an out-of-order delivery, so it changes nothing rather than reapplying an
		// older value on top of a newer one.
		Instant appliedAt = state.positionAt();
		if (appliedAt != null && !event.eventTime().isAfter(appliedAt)) {
			return state;
		}

		Integer position = Payloads.intField(event.payload(), "position");
		if (position == null) {
			// The record is this driver's own and newer, so the watermark moves on; the place the
			// viewer can already see is not overwritten with nothing.
			LOG.warn("position record for {}:{} carries no position this build can read, only the watermark moves",
					event.sessionKey(), event.driverNumber());
			return state.withPositionMark(event.eventTime());
		}

		// The anchor is set once, from the first position record this run - never overwritten by a
		// later one, however far the driver's own position has moved since.
		Integer anchor = state.positionAnchor() != null ? state.positionAnchor() : position;
		DriverState marked = state.withPositionMark(event.eventTime());

		if (Objects.equals(state.position(), position) && Objects.equals(state.positionAnchor(), anchor)) {
			return marked;
		}

		return marked.toBuilder()
				.changedAt(event.eventTime())
				.position(position)
				.positionAnchor(anchor)
				.build();
	}

	private DriverState applyIntervals(DriverState state, RawEvent event) {
		Instant appliedAt = state.intervalsAt();
		if (appliedAt != null && !event.eventTime().isAfter(appliedAt)) {
			return state;
		}

		String gap = gapToLeader(event.payload());
		DriverState marked = state.toBuilder().intervalsAt(event.eventTime()).build();
		if (Objects.equals(state.gapToLeader(), gap)) {
			return marked;
		}
		return marked.toBuilder().changedAt(event.eventTime()).gapToLeader(gap).build();
	}

	/**
	 * A lap record opens lap N and carries lap N's own duration, so the row shows the duration of the
	 * lap before it - and only when the lap held really is N-1. A gap in the numbering, or a lap that
	 * came with no duration, leaves the cell empty rather than naming the wrong lap.
	 */
	private DriverState applyLaps(DriverState state, RawEvent event) {
		Integer lap = Payloads.intField(event.payload(), "lap_number");
		if (lap == null) {
			LOG.warn("laps record for session {} carries no lap number this build can read, dropped", event.sessionKey());
			return state;
		}
		Integer appliedLap = state.lapNumber();
		if (appliedLap != null && lap <= appliedLap) {
			return state;
		}

		Double duration = Payloads.doubleField(event.payload(), "lap_duration");
		Integer heldLap = state.heldLapNumber();
		Double heldDuration = state.heldLapDuration();
		boolean heldIsThePreviousLap = heldLap != null && heldDuration != null && heldLap == lap - 1;
		String lastLap = heldIsThePreviousLap ? formatLapTime(heldDuration) : null;

		return state.toBuilder()
				.changedAt(event.eventTime())
				.lapNumber(lap)
				.heldLap(lap, duration)
				.lastLap(lastLap)
				.build();
	}

	/**
	 * A stint says which tyre is on the car and how old it was when fitted. The stint number is kept
	 * as well, because the first lap on the tyre depends on it - see {@link DriverState#ageOfTyre()}.
	 * The lap the driver will pit on is in the same record and is never read: it is the end of a story
	 * the viewer is still watching.
	 */
	private DriverState applyStints(DriverState state, RawEvent event) {
		Integer stintNumber = Payloads.intField(event.payload(), "stint_number");
		if (stintNumber == null) {
			LOG.warn("stints record for session {} carries no stint number this build can read, dropped", event.sessionKey());
			return state;
		}
		Integer appliedStint = state.stintNumber();
		if (appliedStint != null && stintNumber <= appliedStint) {
			return state;
		}

		return state.toBuilder()
				.changedAt(event.eventTime())
				.stint(stintNumber,
						Payloads.intField(event.payload(), "lap_start"),
						Payloads.stringField(event.payload(), "compound"),
						Payloads.intField(event.payload(), "tyre_age_at_start"))
				.build();
	}

	/**
	 * The gap as text, because OpenF1 sends three different things in this field: a number of
	 * seconds, one of the "+N LAP(S)" strings for a lapped car, and null. Parsing it to a number
	 * would lose a third of a race.
	 *
	 * <p>A numeric zero is the leader's gap to itself, which reads as a mistake on screen, so the row
	 * carries nothing for it.
	 */
	@Nullable
	private static String gapToLeader(JsonNode payload) {
		JsonNode value = payload.get("gap_to_leader");
		if (value == null || value.isNull()) {
			return null;
		}
		if (value.isNumber()) {
			Double gap = Payloads.doubleField(payload, "gap_to_leader");
			if (gap == null || gap == 0) {
				return null;
			}
			return "+" + value.asString();
		}
		return Payloads.stringField(payload, "gap_to_leader");
	}

	/**
	 * Seconds as the timing screen writes them: {@code 84.594} is {@code 1:24.594}.
	 *
	 * <p>Rounded to whole milliseconds first, then split. Formatting the seconds as a decimal would
	 * let a value just under a minute round up inside its own field and print {@code 1:60.000}.
	 */
	private static String formatLapTime(double seconds) {
		long millis = Math.round(seconds * 1000);
		return String.format(Locale.ROOT, "%d:%02d.%03d", millis / 60_000, millis % 60_000 / 1000, millis % 1000);
	}

	/** {@code drivers} is SESSION-keyed, so its driver number is only in the payload; {@code position} carries it in the envelope. */
	@Nullable
	private static Integer driverNumber(StreamType type, RawEvent event) {
		if (type.partitionKey() == StreamType.PartKey.DRIVER) {
			return event.driverNumber();
		}
		return Payloads.driverNumber(event);
	}
}

package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.state.DriverKey;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import jakarta.annotation.Nullable;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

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
		StreamType type = StreamType.byId(event.type());
		Integer driverNumber = driverNumber(type, event);
		if (driverNumber == null) {
			LOG.warn("{} record for session {} carries no driver number, dropped", type.id(), event.sessionKey());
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
		store.put(storeKey, updated);

		if (updated.version() > 0) {
			context.forward(record.withKey(storeKey).withValue(updated.toRow(key)));
		}
	}

	private DriverState apply(StreamType type, DriverState state, RawEvent event) {
		return switch (type) {
			case DRIVERS -> applyRoster(state, event);
			case POSITION -> applyPosition(state, event);
			default -> {
				LOG.warn("{} is not read by this processor, dropped", type.id());
				yield state;
			}
		};
	}

	private DriverState applyRoster(DriverState state, RawEvent event) {
		JsonNode payload = event.payload();
		String code = text(payload, "name_acronym");
		String fullName = text(payload, "full_name");
		String teamName = text(payload, "team_name");
		String teamColour = text(payload, "team_colour");

		if (Objects.equals(state.code(), code) && Objects.equals(state.fullName(), fullName)
				&& Objects.equals(state.teamName(), teamName) && Objects.equals(state.teamColour(), teamColour)) {
			return state;
		}

		return new DriverState(state.runId(), state.version() + 1, event.eventTime(), code, fullName, teamName,
				teamColour, state.position(), state.positionAnchor(), state.positionAt());
	}

	private DriverState applyPosition(DriverState state, RawEvent event) {
		// The watermark: a position record no newer than the last one applied is a duplicate or a
		// straggler from an out-of-order delivery, so it changes nothing rather than reapplying an
		// older value on top of a newer one.
		if (state.positionAt() != null && !event.eventTime().isAfter(state.positionAt())) {
			return state;
		}

		Integer position = intValue(event.payload(), "position");
		// The anchor is set once, from the first position record this run - never overwritten by a
		// later one, however far the driver's own position has moved since.
		Integer anchor = state.positionAnchor() != null ? state.positionAnchor() : position;
		DriverState marked = new DriverState(state.runId(), state.version(), state.eventTime(), state.code(),
				state.fullName(), state.teamName(), state.teamColour(), state.position(), state.positionAnchor(), event.eventTime());

		if (Objects.equals(state.position(), position) && Objects.equals(state.positionAnchor(), anchor)) {
			return marked;
		}

		return new DriverState(state.runId(), marked.version() + 1, event.eventTime(), marked.code(), marked.fullName(),
				marked.teamName(), marked.teamColour(), position, anchor, event.eventTime());
	}

	/** {@code drivers} is SESSION-keyed, so its driver number is only in the payload; {@code position} carries it in the envelope. */
	private static Integer driverNumber(StreamType type, RawEvent event) {
		if (type == StreamType.DRIVERS) {
			return intValue(event.payload(), StreamType.PartKey.DRIVER.field());
		}
		return event.driverNumber();
	}

	@Nullable
	private static String text(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		return value != null && !value.isNull() ? value.asString() : null;
	}

	@Nullable
	private static Integer intValue(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		return value != null && !value.isNull() ? value.asInt() : null;
	}
}

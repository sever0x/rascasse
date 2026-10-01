package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.state.DriverKey;
import io.github.sever0x.opentelemetry.processor.state.Payloads;
import io.github.sever0x.opentelemetry.processor.topology.LapReveal.HeldLap;
import jakarta.annotation.Nullable;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Opens the sectors of each driver's open lap as the broadcast drives past them, and forwards a
 * {@link LapProgress} under {@code "<sessionKey>:<driverNumber>"}.
 *
 * <p>Reads two kinds of record, both keyed by the session: a {@code laps} record off
 * {@code session-laps}, and a {@link BroadcastTick} off {@code broadcast.clock}. A lap record replaces
 * the driver's open lap in the {@code lap-progress} store if it carries a later lap, and forwards
 * nothing. The tick is the only clock: between two records the processor has no time of the broadcast
 * of its own, and the stream time of Kafka is the wall time of the send. On a tick, sector {@code i} of
 * a lap is open when {@code date_start + s1 + ... + si <= playhead}. Each driver whose open lap or count
 * of open sectors changed since the last send gets one {@link LapProgress}, with a version one higher;
 * a driver the tick leaves unchanged gets nothing.
 *
 * <p>Both kinds of record carry their run. A newer run clears every key of the session first, an older
 * one is dropped. The store holds the run under {@code "<sessionKey>"} and one driver's lap under
 * {@code "<sessionKey>:<driverNumber>"}, so a tick reaches every driver of its session by a prefix scan.
 *
 * <p>The node never throws on a record it cannot read: such a record is logged and dropped.
 */
public class LapProgressProcessor implements Processor<String, Object, String, LapProgress> {

	/** Name of the {@code lap-progress} store this processor is wired to in {@link SessionTopology}. */
	public static final String STORE_NAME = "lap-progress";

	private static final Logger LOG = LoggerFactory.getLogger(LapProgressProcessor.class);

	private KeyValueStore<String, LapProgressValue> store;
	private ProcessorContext<String, LapProgress> context;

	@Override
	public void init(ProcessorContext<String, LapProgress> context) {
		this.context = context;
		this.store = context.getStateStore(STORE_NAME);
	}

	@Override
	public void process(Record<String, Object> record) {
		switch (record.value()) {
			case BroadcastTick tick -> onTick(record, tick);
			case RawEvent event -> onLap(event);
			case null, default -> LOG.warn("lap-progress record is neither a tick nor a lap, dropped");
		}
	}

	private void onLap(RawEvent event) {
		if (event.payload() == null) {
			LOG.warn("laps record for session {} carries no payload, dropped", event.sessionKey());
			return;
		}
		Integer driver = event.driverNumber() != null ? event.driverNumber() : Payloads.driverNumber(event);
		HeldLap lap = HeldLap.of(event.payload());
		if (driver == null || lap == null) {
			LOG.warn("laps record for session {} carries no driver or lap number this build can read, dropped", event.sessionKey());
			return;
		}
		if (!inRun(event.sessionKey(), event.runId())) {
			return;
		}
		String key = new DriverKey(event.sessionKey(), driver).format();
		LapProgressValue held = store.get(key);
		if (held == null) {
			held = LapProgressValue.run(event.runId());
		} else {
			HeldLap open = held.lap();
			if (open != null && open.number() >= lap.number()) {
				return;
			}
		}
		store.put(key, held.withLap(lap, Payloads.instantField(event.payload(), "date_start")));
	}

	private void onTick(Record<String, Object> record, BroadcastTick tick) {
		if (!inRun(tick.sessionKey(), tick.runId())) {
			return;
		}
		List<KeyValue<String, LapProgressValue>> drivers = new ArrayList<>();
		try (KeyValueIterator<String, LapProgressValue> scan = store.prefixScan(tick.sessionKey() + ":", Serdes.String().serializer())) {
			scan.forEachRemaining(drivers::add);
		}
		for (KeyValue<String, LapProgressValue> entry : drivers) {
			LapProgressValue held = entry.value;
			HeldLap lap = held.lap();
			if (lap == null) {
				continue;
			}
			int opened = opened(lap, held.dateStart(), tick.playhead());
			if (lap.number() == held.sentLap() && opened == held.sentOpened()) {
				continue;
			}
			LapProgressValue sent = held.sent(opened);
			store.put(entry.key, sent);
			context.forward(record.withKey(entry.key).withValue(progress(DriverKey.parse(entry.key), lap, sent)));
		}
	}

	/**
	 * Whether a record of {@code runId} belongs to the run the session is on. A newer run, or the first
	 * one, clears the session and becomes its run; an older one is logged and refused.
	 */
	private boolean inRun(long sessionKey, Instant runId) {
		String sessionId = String.valueOf(sessionKey);
		LapProgressValue held = store.get(sessionId);
		if (held == null || runId.isAfter(held.runId())) {
			clear(sessionKey);
			store.put(sessionId, LapProgressValue.run(runId));
			return true;
		}
		if (runId.isBefore(held.runId())) {
			LOG.warn("lap-progress record for session {} belongs to a run older than the one applied there, dropped", sessionId);
			return false;
		}
		return true;
	}

	/**
	 * How many sectors of {@code lap} end at or before {@code playhead}. Counting stops at the first
	 * sector with no time: the end of every sector after it is unknown too.
	 */
	static int opened(HeldLap lap, @Nullable Instant dateStart, Instant playhead) {
		if (dateStart == null) {
			return 0;
		}
		Instant end = dateStart;
		int opened = 0;
		for (Double duration : Arrays.asList(lap.sector1(), lap.sector2(), lap.sector3())) {
			if (duration == null) {
				break;
			}
			end = end.plusMillis(Math.round(duration * 1000));
			if (end.isAfter(playhead)) {
				break;
			}
			opened++;
		}
		return opened;
	}

	/** The value on the topic: the first {@code sentOpened} sectors of the lap, the others {@code null}. */
	private static LapProgress progress(DriverKey driver, HeldLap lap, LapProgressValue sent) {
		List<Double> durations = Arrays.asList(lap.sector1(), lap.sector2(), lap.sector3());
		List<List<Integer>> codes = Arrays.asList(lap.segments1(), lap.segments2(), lap.segments3());
		List<String> sectors = new ArrayList<>(durations.size());
		List<List<Integer>> segments = new ArrayList<>(codes.size());
		for (int i = 0; i < durations.size(); i++) {
			boolean open = i < sent.sentOpened();
			sectors.add(open ? LapReveal.sectorTime(durations.get(i)) : null);
			segments.add(open ? codes.get(i) : null);
		}
		return new LapProgress(driver.sessionKey(), driver.driverNumber(), sent.runId(), sent.version(), lap.number(),
				sectors, segments);
	}

	/** Deletes the run of the session and every driver lap of it. */
	private void clear(long sessionKey) {
		String sessionId = String.valueOf(sessionKey);
		List<String> keys = new ArrayList<>();
		try (KeyValueIterator<String, LapProgressValue> drivers = store.prefixScan(sessionId + ":", Serdes.String().serializer())) {
			drivers.forEachRemaining(entry -> keys.add(entry.key));
		}
		keys.forEach(store::delete);
		store.delete(sessionId);
	}
}

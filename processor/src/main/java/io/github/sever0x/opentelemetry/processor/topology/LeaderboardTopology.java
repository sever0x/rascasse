package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import io.github.sever0x.opentelemetry.processor.state.Payloads;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Builds the topology: the driver-keyed streams {@code position}, {@code intervals}, {@code laps} and
 * {@code stints}, merged with a repartitioned {@code drivers.raw}, joined by {@link EnrichProcessor}
 * against the {@code driver-state} store, out to {@code leaderboard.enriched}. The sources come from
 * {@link RawSources}, which the session branch shares.
 *
 * <p>{@code drivers} is re-keyed to the driver number as a string, matching {@code position.raw}'s own
 * key, so the two land on the same partition ({@code Serdes.String()} produces the same bytes as the
 * {@code StringSerializer} replay keys with). Both sides declare their serdes explicitly: without one,
 * Kafka Streams falls back to {@code default.key.serde}/{@code default.value.serde}, which this topology
 * does not set, and startup fails instead of silently picking the wrong wire format.
 */
public final class LeaderboardTopology {

	private static final Logger LOG = LoggerFactory.getLogger(LeaderboardTopology.class);

	private static final int ROSTER_PARTITIONS = 20;

	private LeaderboardTopology() {
	}

	public static KStream<String, EnrichedRow> define(StreamsBuilder builder, RawSources sources, ProcessorProperties properties) {
		Serde<RawEvent> rawEventSerde = ProcessorSerdes.rawEvent();

		builder.addStateStore(driverStateStoreBuilder(properties));

		KStream<String, RawEvent> position = sources.stream(StreamType.POSITION);
		KStream<String, RawEvent> intervals = sources.stream(StreamType.INTERVALS);
		KStream<String, RawEvent> laps = sources.stream(StreamType.LAPS);
		KStream<String, RawEvent> stints = sources.stream(StreamType.STINTS);

		KStream<String, RawEvent> roster = sources.stream(StreamType.DRIVERS)
				// Dropped before the re-key, not inside the processor: the key selector runs first, and
				// a record with no readable driver number has no key to be re-partitioned under. An
				// exception here would reach processing.exception.handler and kill the stream thread.
				.filter((key, event) -> {
					if (Payloads.driverNumber(event) != null) {
						return true;
					}
					LOG.warn("Roster record for session {} carries no driver number this build can read, dropped",
							event.sessionKey());
					return false;
				})
				.selectKey((key, event) -> String.valueOf(Payloads.driverNumber(event)))
				.repartition(Repartitioned.<String, RawEvent>as("roster")
						.withKeySerde(Serdes.String())
						.withValueSerde(rawEventSerde)
						.withNumberOfPartitions(ROSTER_PARTITIONS));

		KStream<String, EnrichedRow> enriched = position.merge(intervals).merge(laps).merge(stints).merge(roster)
				.process(EnrichProcessor::new, EnrichProcessor.STORE_NAME);
		enriched.to(Topics.LEADERBOARD_ENRICHED, Produced.with(Serdes.String(), ProcessorSerdes.enrichedRow()));
		return enriched;
	}

	/** The {@code driver-state} store builder, backed by {@link ProcessorProperties#getStoreType()}. */
	public static StoreBuilder<KeyValueStore<String, DriverState>> driverStateStoreBuilder(ProcessorProperties properties) {
		KeyValueBytesStoreSupplier supplier = "rocksdb".equals(properties.getStoreType())
				? Stores.persistentKeyValueStore(EnrichProcessor.STORE_NAME)
				: Stores.inMemoryKeyValueStore(EnrichProcessor.STORE_NAME);
		return Stores.keyValueStoreBuilder(supplier, Serdes.String(), ProcessorSerdes.driverState())
				.withLoggingEnabled(Map.of());
	}
}

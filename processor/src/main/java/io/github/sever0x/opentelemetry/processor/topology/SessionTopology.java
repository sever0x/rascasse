package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.session.QualifyingRules;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;

import java.util.List;
import java.util.Map;

/**
 * Builds the three session branches next to the leaderboard row, on the same {@link RawSources}:
 * <ul>
 *   <li>the feed - {@link FeedMapper} on each of {@code race_control}, {@code overtakes},
 *       {@code team_radio} and {@code stints}, each with its own sink on {@code session.feed};</li>
 *   <li>the session - {@link SessionProcessor} over the {@code session-state} store, fed by
 *       {@code race_control}, {@code weather}, {@code session-laps} and the standings before the
 *       session, out to {@code session.state};</li>
 *   <li>the results - {@link ResultsProcessor} over the {@code session-results} store, fed by the
 *       streams replay sends after the timeline, out to {@code session.results}.</li>
 * </ul>
 *
 * <p>The best lap of a session depends on the laps of every driver, so {@code laps} - keyed by driver,
 * on twenty partitions - is re-keyed by session and brought onto one partition as
 * {@code session-laps}. The session and the results each run in one task.
 *
 * <p>The feed merges nothing. A merge of {@code stints} (read on twenty partitions by the row) with
 * {@code race_control} would put the row and the session into one subtopology of twenty tasks, and the
 * {@code session-state} store with them.
 */
public final class SessionTopology {

	private static final int SESSION_PARTITIONS = 1;

	/**
	 * The streams the session folds besides race control and its own laps. The standings before the
	 * session are session-keyed on one partition, like weather, so they join the session's one task.
	 */
	private static final List<StreamType> SESSION_INPUTS = List.of(StreamType.WEATHER, StreamType.CHAMPIONSHIP_DRIVERS_BEFORE,
			StreamType.CHAMPIONSHIP_TEAMS_BEFORE);

	/** The streams replay sends once the timeline has run out, besides the classification. */
	private static final List<StreamType> RESULT_INPUTS = List.of(StreamType.STARTING_GRID, StreamType.CHAMPIONSHIP_DRIVERS,
			StreamType.CHAMPIONSHIP_TEAMS);

	private SessionTopology() {
	}

	public static void define(StreamsBuilder builder, RawSources sources, ProcessorProperties properties) {
		FeedMapper.define(sources);

		KStream<String, RawEvent> sessionLaps = sources.stream(StreamType.LAPS)
				.selectKey((key, event) -> String.valueOf(event.sessionKey()))
				.repartition(Repartitioned.<String, RawEvent>as("session-laps")
						.withKeySerde(Serdes.String())
						.withValueSerde(ProcessorSerdes.rawEvent())
						.withNumberOfPartitions(SESSION_PARTITIONS));

		builder.addStateStore(storeBuilder(SessionProcessor.STORE_NAME, ProcessorSerdes.sessionStoreValue(), properties));
		QualifyingRules rules = properties.getQualifying().toRules();
		KStream<String, RawEvent> session = sources.stream(StreamType.RACE_CONTROL).merge(sessionLaps);
		for (StreamType input : SESSION_INPUTS) {
			session = session.merge(sources.stream(input));
		}
		session.process(() -> new SessionProcessor(rules), SessionProcessor.STORE_NAME)
				.to(Topics.SESSION_STATE, Produced.with(Serdes.String(), ProcessorSerdes.sessionState()));

		builder.addStateStore(storeBuilder(LapProgressProcessor.STORE_NAME, ProcessorSerdes.lapProgressValue(), properties));
		KStream<String, Object> clock = builder.stream(Topics.BROADCAST_CLOCK, Consumed.with(Serdes.String(), ProcessorSerdes.broadcastTick()))
				.mapValues(tick -> (Object) tick);
		sessionLaps.mapValues(lap -> (Object) lap).merge(clock)
				.process(LapProgressProcessor::new, LapProgressProcessor.STORE_NAME)
				.to(Topics.SESSION_LAPS, Produced.with(Serdes.String(), ProcessorSerdes.lapProgress()));

		builder.addStateStore(storeBuilder(ResultsProcessor.STORE_NAME, ProcessorSerdes.sessionResults(), properties));
		KStream<String, RawEvent> results = sources.stream(StreamType.SESSION_RESULT);
		for (StreamType input : RESULT_INPUTS) {
			results = results.merge(sources.stream(input));
		}
		results.process(ResultsProcessor::new, ResultsProcessor.STORE_NAME)
				.to(Topics.SESSION_RESULTS, Produced.with(Serdes.String(), ProcessorSerdes.sessionResults()));
	}

	/** A store with a changelog, in memory or in RocksDB as {@link ProcessorProperties#getStoreType()} says. */
	static <V> StoreBuilder<KeyValueStore<String, V>> storeBuilder(String name, Serde<V> valueSerde, ProcessorProperties properties) {
		KeyValueBytesStoreSupplier supplier = "rocksdb".equals(properties.getStoreType())
				? Stores.persistentKeyValueStore(name)
				: Stores.inMemoryKeyValueStore(name);
		return Stores.keyValueStoreBuilder(supplier, Serdes.String(), valueSerde).withLoggingEnabled(Map.of());
	}
}

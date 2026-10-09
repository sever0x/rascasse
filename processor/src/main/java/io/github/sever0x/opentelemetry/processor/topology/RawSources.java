package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;

import java.util.EnumMap;
import java.util.Map;

/**
 * The one source of each {@code <stream>.raw} topic in the application. Kafka Streams refuses a second
 * {@code builder.stream(...)} of a topic the builder already reads, and {@code laps}, {@code stints}
 * and {@code race_control} each feed more than one branch. So no branch calls {@code builder.stream}
 * itself: each asks this class, and every branch that asks for a stream gets the same {@link KStream}.
 *
 * <p>A source is built the first time a branch asks for it, so a topology reads only the topics its
 * branches use. Build one instance per {@link StreamsBuilder} and hand it to every {@code define}.
 * Not thread-safe; a topology is built on one thread.
 */
public final class RawSources {

	private final StreamsBuilder builder;
	private final Consumed<String, RawEvent> consumed = Consumed.with(Serdes.String(), ProcessorSerdes.rawEvent());
	private final Map<StreamType, KStream<String, RawEvent>> streams = new EnumMap<>(StreamType.class);

	public RawSources(StreamsBuilder builder) {
		this.builder = builder;
	}

	/** The records of {@code type}, keyed as replay keys them: by driver number or by session key. */
	public KStream<String, RawEvent> stream(StreamType type) {
		return streams.computeIfAbsent(type, t -> builder.stream(t.topic(), consumed));
	}
}

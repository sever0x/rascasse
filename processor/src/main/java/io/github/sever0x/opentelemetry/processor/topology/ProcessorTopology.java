package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import org.apache.kafka.streams.StreamsBuilder;

/**
 * Builds the whole application topology on one {@link StreamsBuilder}: the leaderboard row and the
 * session, feed and results branches, all fed by one {@link RawSources}.
 */
public final class ProcessorTopology {

	private ProcessorTopology() {
	}

	public static RawSources define(StreamsBuilder builder, ProcessorProperties properties) {
		RawSources sources = new RawSources(builder);
		LeaderboardTopology.define(builder, sources, properties);
		SessionTopology.define(builder, sources, properties);
		return sources;
	}
}

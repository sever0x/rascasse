package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import jakarta.annotation.Nullable;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Produced;

import java.util.List;

public final class FeedMapper {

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

	@Nullable
	public static FeedEvent map(RawEvent event) {
		return null;
	}
}

package io.github.sever0x.opentelemetry.replay.reader;

import java.time.Instant;
import java.util.List;

/**
 * Outcome of reading one session manifest: the streams to replay (each with its {@code StreamType}
 * and resolved blob keys) plus the session metadata the downstream pipeline needs - {@code sessionKey}
 * for SESSION-keyed Kafka records and {@code sessionStart} as the fallback event time for
 * DERIVED_TIME/STATIC streams.
 */
public record ResolvedManifest(
		long sessionKey,
		Instant sessionStart,
		List<ResolvedStream> streams
) {}

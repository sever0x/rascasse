package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;

import java.util.List;

public record ResolvedStream(StreamType type, List<String> files) {
}

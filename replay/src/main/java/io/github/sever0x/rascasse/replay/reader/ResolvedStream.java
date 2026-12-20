package io.github.sever0x.rascasse.replay.reader;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;

import java.util.List;

public record ResolvedStream(StreamType type, List<String> files) {
}

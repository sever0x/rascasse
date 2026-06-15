package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import jakarta.annotation.Nullable;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Component
public class ManifestReader {

	private final ReplayProperties replayProperties;

	private final SessionIndexReader sessionIndexReader;

	private final ObjectMapper objectMapper;

	private final BlobStore blobStore;

	public ManifestReader(ReplayProperties replayProperties, SessionIndexReader sessionIndexReader, ObjectMapper objectMapper, BlobStore blobStore) {
		this.replayProperties = replayProperties;
		this.sessionIndexReader = sessionIndexReader;
		this.objectMapper = objectMapper;
		this.blobStore = blobStore;
	}

	@Nullable
	public ManifestStream read4Session() {
		long sessionKey = replayProperties.getSessionKey();
		var manifestStream = new ManifestStream();
		if (sessionKey < 1) {
			return manifestStream;
		}

		Optional<SessionIndex.Entry> entry = sessionIndexReader.findSession(replayProperties.getBucket(), sessionKey);
		entry.ifPresent(session -> {
			var manifest = objectMapper.readValue(blobStore.getObject(replayProperties.getBucket(), session.path() + "/_manifest.json"), SessionManifest.class);
			manifestStream.setStreams(getAllFiles(manifest, session.path()));
		});
		return manifestStream;
	}

	private List<ResolvedStream> getAllFiles(SessionManifest manifest, String path) {
		List<ResolvedStream> streams = new ArrayList<>();
		for (SessionManifest.StreamEntry stream : manifest.streams()) {
			if (stream.records() == 0) {
				continue;
			}
			var resolvedStream = new ResolvedStream(StreamType.valueOf(stream.type()), new ArrayList<>());
			if (stream.chunks() == null || stream.chunks().isEmpty()) {
				resolvedStream.files().add(path + "/" + stream.file());
			} else {
				for (SessionManifest.StreamEntry.Chunk chunk : stream.chunks()) {
					resolvedStream.files().add(path + "/" + chunk.file());
				}
			}
			streams.add(resolvedStream);
		}
		return streams;
	}


}

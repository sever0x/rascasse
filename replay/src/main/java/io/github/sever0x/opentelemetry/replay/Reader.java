package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Component
public class Reader {

	private final ReplayProperties replayProperties;

	private final SessionIndexReader sessionIndexReader;

	private final ObjectMapper objectMapper;

	private final BlobStore blobStore;

	public Reader(ReplayProperties replayProperties, SessionIndexReader sessionIndexReader, ObjectMapper objectMapper, BlobStore blobStore) {
		this.replayProperties = replayProperties;
		this.sessionIndexReader = sessionIndexReader;
		this.objectMapper = objectMapper;
		this.blobStore = blobStore;
	}

	public void read() {
		long sessionKey = replayProperties.getSessionKey();
		if (sessionKey < 1) {
			return;
		}

		Optional<SessionIndex.Entry> entry = sessionIndexReader.findSession(replayProperties.getBucket(), sessionKey);
		entry.ifPresent(session -> {
			var manifest = objectMapper.readValue(blobStore.getObject(replayProperties.getBucket(), session.path() + "/_manifest.json"), SessionManifest.class);
			System.out.println(getAllFiles(manifest));
		});
	}

	private List<String> getAllFiles(SessionManifest manifest) {
		List<String> files = new ArrayList<>();
		for (SessionManifest.StreamEntry stream : manifest.streams()) {
			if (stream.chunks().isEmpty()) {
				files.add(stream.file());
			} else {

			}
		}
		return files;
	}
}

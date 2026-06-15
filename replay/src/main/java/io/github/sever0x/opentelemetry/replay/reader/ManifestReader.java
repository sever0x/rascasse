package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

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

	public ResolvedManifest readForSession() {
		long sessionKey = replayProperties.getSessionKey();
		if (sessionKey < 1) {
			throw new IllegalStateException("replay.session-key must be set (> 0)");
		}

		String bucket = replayProperties.getBucket();
		SessionIndex.Entry session = sessionIndexReader.findSession(bucket, sessionKey).orElseThrow(() -> new IllegalStateException("session-key %d not found in index".formatted(sessionKey)));

		SessionManifest manifest = objectMapper.readValue(blobStore.getObject(bucket, session.path() + "/_manifest.json"), SessionManifest.class);

		return new ResolvedManifest(sessionKey, sessionStart(manifest), resolveStreams(manifest, session.path()));
	}

	private List<ResolvedStream> resolveStreams(SessionManifest manifest, String path) {
		List<ResolvedStream> streams = new ArrayList<>();
		for (SessionManifest.StreamEntry stream : manifest.streams()) {
			if (stream.records() == 0) {
				// Empty checkpoint: the loader recorded the stream but wrote no blob - the file is absent.
				continue;
			}
			List<String> files = new ArrayList<>();
			if (stream.chunks() == null || stream.chunks().isEmpty()) {
				files.add(path + "/" + stream.file());
			} else {
				for (SessionManifest.StreamEntry.Chunk chunk : stream.chunks()) {
					files.add(path + "/" + chunk.file());
				}
			}
			streams.add(new ResolvedStream(StreamType.valueOf(stream.type()), files));
		}
		return streams;
	}

	private Instant sessionStart(SessionManifest manifest) {
		String dateStart = manifest.session() != null ? manifest.session().dateStart() : null;
		return dateStart != null ? OffsetDateTime.parse(dateStart).toInstant() : null;
	}
}

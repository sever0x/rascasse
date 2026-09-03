package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import jakarta.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

@Component
public class ManifestReader {

	private static final Logger LOG = LoggerFactory.getLogger(ManifestReader.class);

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

	public ResolvedManifest readForSession(long sessionKey) {
		if (sessionKey < 1) {
			throw new IllegalStateException("replay.session-key must be set (> 0)");
		}

		String bucket = replayProperties.getBucket();
		SessionIndex.Entry session = sessionIndexReader.findSession(bucket, sessionKey).orElseThrow(() -> new IllegalStateException("session-key %d not found in index".formatted(sessionKey)));

		SessionManifest manifest = objectMapper.readValue(blobStore.getObject(bucket, session.path() + "/_manifest.json"), SessionManifest.class);

		return new ResolvedManifest(sessionKey, sessionStart(manifest, sessionKey), resolveStreams(manifest, session.path()));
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

	/**
	 * The timeline anchor: fallback event time for records whose own timestamp is missing (the
	 * out-lap's {@code date_start}, a stint that cannot be joined to a lap) and the timestamp carried
	 * by the STATIC snapshot.
	 *
	 * <p>Resolved in order: the session's planned start, then the first event actually seen during
	 * ingestion. If neither is known the replay is rejected here - a null anchor otherwise travels
	 * all the way into the merge comparator and surfaces mid-broadcast as an unrelated NPE.
	 */
	private Instant sessionStart(SessionManifest manifest, long sessionKey) {
		Instant planned = parseInstant(manifest.session() != null ? manifest.session().dateStart() : null);
		if (planned != null) {
			return planned;
		}
		Instant firstIngested = parseInstant(manifest.timeRange() != null ? manifest.timeRange().first() : null);
		if (firstIngested != null) {
			LOG.warn("Manifest for session {} carries no session.dateStart; anchoring the timeline to the first ingested event {}", sessionKey, firstIngested);
			return firstIngested;
		}
		throw new IllegalStateException(
				"Manifest for session %d has neither session.dateStart nor timeRange.first - cannot anchor the replay timeline".formatted(sessionKey));
	}

	@Nullable
	private Instant parseInstant(@Nullable String value) {
		if (value == null || value.isBlank()) {
			return null;
		}
		try {
			return OffsetDateTime.parse(value).toInstant();
		} catch (DateTimeParseException e) {
			LOG.warn("Ignoring unparseable manifest timestamp '{}'", value, e);
			return null;
		}
	}
}

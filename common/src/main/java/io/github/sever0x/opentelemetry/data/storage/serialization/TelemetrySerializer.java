package io.github.sever0x.opentelemetry.data.storage.serialization;

import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.zip.GZIPOutputStream;

public class TelemetrySerializer {

	private final ObjectMapper objectMapper;

	public TelemetrySerializer(ObjectMapper objectMapper) {
		this.objectMapper = objectMapper;
	}

	/**
	 * Serializes records as gzipped JSONL - one JSON document per line, the archive's on-disk format.
	 *
	 * <p>A write failure is rethrown rather than logged: the half-written buffer would otherwise be
	 * stored as a complete blob and checkpointed in the manifest, leaving a truncated stream that
	 * looks fully ingested. Propagating fails the session instead, which {@code ApiDataLoader}
	 * already catches and resumes on the next run.
	 */
	public byte[] toJsonlGzip(List<?> records) {
		ByteArrayOutputStream buf = new ByteArrayOutputStream();
		try (GZIPOutputStream gzip = new GZIPOutputStream(buf)) {
			for (var record : records) {
				gzip.write(objectMapper.writeValueAsBytes(record));
				gzip.write('\n');
			}
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to archive %d record(s) as gzipped JSONL".formatted(records.size()), e);
		}
		return buf.toByteArray();
	}
}

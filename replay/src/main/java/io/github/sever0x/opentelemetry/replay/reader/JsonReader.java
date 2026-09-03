package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

@Component
public class JsonReader {
	private final ReplayProperties replayProperties;
	private final BlobStore blobStore;
	private final ObjectMapper objectMapper;

	public JsonReader(ReplayProperties replayProperties, BlobStore blobStore, ObjectMapper objectMapper) {
		this.replayProperties = replayProperties;
		this.blobStore = blobStore;
		this.objectMapper = objectMapper;
	}

	/**
	 * Opens one gz-JSONL blob as a lazy stream of parsed lines. The caller owns the stream and must
	 * close it - closing releases the underlying blob handle.
	 */
	public Stream<JsonNode> readLines(String key) throws IOException {
		String bucket = replayProperties.getBucket();
		InputStream raw = blobStore.getObject(bucket, key);
		BufferedReader br;
		try {
			br = new BufferedReader(new InputStreamReader(new GZIPInputStream(raw), StandardCharsets.UTF_8));
		} catch (IOException | RuntimeException e) {
			// A truncated or non-gzip blob fails in the GZIPInputStream constructor, before any
			// close-on-terminal-op exists. The handle we already own has to be released here or a
			// replay over a damaged archive leaks one descriptor per file it touches.
			closeQuietly(raw, e);
			throw e;
		}

		return br.lines()
				.map(objectMapper::readTree)
				.onClose(() -> {
					try {
						br.close();
					} catch (IOException e) {
						throw new UncheckedIOException(e);
					}
				});
	}

	private void closeQuietly(InputStream stream, Throwable cause) {
		try {
			stream.close();
		} catch (IOException suppressed) {
			cause.addSuppressed(suppressed);
		}
	}
}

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

	public Stream<JsonNode> readLines(String key) throws IOException {
		String bucket = replayProperties.getBucket();
		InputStream raw = blobStore.getObject(bucket, key);
		var gz = new GZIPInputStream(raw);
		var br = new BufferedReader(new InputStreamReader(gz, StandardCharsets.UTF_8));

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
}

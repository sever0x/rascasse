package io.github.sever0x.opentelemetry.data.storage.serialization;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.zip.GZIPOutputStream;

@Component
public class TelemetrySerializer {

	private final Logger LOG = LoggerFactory.getLogger(TelemetrySerializer.class);

	private final ObjectMapper objectMapper;

	public TelemetrySerializer(ObjectMapper objectMapper) {
		this.objectMapper = objectMapper;
	}

	public byte[] toJsonlGzip(List<?> records) {
		ByteArrayOutputStream buf = new ByteArrayOutputStream();
		try (GZIPOutputStream gzip = new GZIPOutputStream(buf)) {
			for (var record : records) {
				gzip.write(objectMapper.writeValueAsBytes(record));
				gzip.write('\n');
			}
		} catch (IOException e) {
			LOG.error("An error occurred while archiving", e);
		}
		return buf.toByteArray();
	}
}

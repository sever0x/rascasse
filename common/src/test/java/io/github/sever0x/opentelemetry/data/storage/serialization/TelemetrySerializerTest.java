package io.github.sever0x.opentelemetry.data.storage.serialization;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetrySerializerTest {

	private record Sample(int driverNumber, String date) {}

	private final TelemetrySerializer serializer = new TelemetrySerializer(new ObjectMapper());

	@Test
	void writesOneJsonDocumentPerLine() throws IOException {
		byte[] archived = serializer.toJsonlGzip(List.of(
				new Sample(1, "2023-05-28T13:00:00Z"),
				new Sample(44, "2023-05-28T13:00:01Z")));

		assertThat(unzip(archived)).containsExactly(
				"{\"driverNumber\":1,\"date\":\"2023-05-28T13:00:00Z\"}",
				"{\"driverNumber\":44,\"date\":\"2023-05-28T13:00:01Z\"}");
	}

	@Test
	void producesAValidEmptyArchiveForNoRecords() throws IOException {
		// The loader checkpoints "no data" streams without writing a blob, but a caller that does
		// archive an empty batch must still get a readable gz member back, not a zero-length file.
		assertThat(unzip(serializer.toJsonlGzip(List.of()))).isEmpty();
	}

	private List<String> unzip(byte[] archived) throws IOException {
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(
				new GZIPInputStream(new ByteArrayInputStream(archived)), StandardCharsets.UTF_8))) {
			return reader.lines().toList();
		}
	}
}

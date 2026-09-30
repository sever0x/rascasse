package io.github.sever0x.opentelemetry.event;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares a contract value with its golden file in {@code contracts/}. The golden file is written by
 * hand, so it pins the wire shape independently of the record: names, order, and values.
 */
final class ContractJson {

	static final ObjectMapper MAPPER = JsonMapper.builder().findAndAddModules().build();

	private ContractJson() {
	}

	static String golden(String name) {
		try (InputStream in = ContractJson.class.getResourceAsStream("/contracts/" + name)) {
			if (in == null) {
				throw new IllegalStateException("No golden file contracts/" + name);
			}
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/**
	 * Asserts that {@code value} writes the golden JSON byte for byte once whitespace is gone (so field
	 * order counts), and that the golden JSON reads back as {@code value}.
	 */
	static <T> void assertMatchesGolden(T value, String name) {
		String golden = golden(name);
		String expected = MAPPER.writeValueAsString(MAPPER.readTree(golden));

		assertThat(MAPPER.writeValueAsString(value)).isEqualTo(expected);
		assertThat(MAPPER.readValue(golden, value.getClass())).isEqualTo(value);
	}
}

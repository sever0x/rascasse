package io.github.sever0x.opentelemetry.data.storage;

import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.serialization.TelemetrySerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import tools.jackson.databind.ObjectMapper;

/**
 * Registers the shared archive beans for any module that depends on {@code common}.
 * Loader and replay get {@link BlobStore}, {@link StorageKeyBuilder} and {@link TelemetrySerializer}
 * just by declaring the dependency - no component scanning of common's packages required.
 *
 * <p>{@link #telemetrySerializer(ObjectMapper)} receives the application's {@link ObjectMapper}
 * by injection. Every bean is conditional so an application can override any of them with its own
 * definition.
 */
@AutoConfiguration
public class StorageAutoConfiguration {

	@Bean
	@ConditionalOnMissingBean
	public BlobStore blobStore(@Value("${blob-store.local.root-directory:./blob-store}") String rootDirectory) {
		return new LocalBlobStore(rootDirectory);
	}

	@Bean
	@ConditionalOnMissingBean
	public StorageKeyBuilder storageKeyBuilder() {
		return new StorageKeyBuilder();
	}

	@Bean
	@ConditionalOnMissingBean
	public TelemetrySerializer telemetrySerializer(ObjectMapper objectMapper) {
		return new TelemetrySerializer(objectMapper);
	}

	@Bean
	@ConditionalOnMissingBean
	public SessionIndexReader sessionIndexReader(BlobStore blobStore, StorageKeyBuilder storageKeyBuilder, ObjectMapper objectMapper) {
		return new SessionIndexReader(blobStore, storageKeyBuilder, objectMapper);
	}
}

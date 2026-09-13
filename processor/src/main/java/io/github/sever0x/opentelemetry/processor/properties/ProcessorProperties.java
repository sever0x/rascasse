package io.github.sever0x.opentelemetry.processor.properties;

import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "processor")
public class ProcessorProperties {

	// memory keeps the twenty-or-so keys of one session on the JVM heap and restores them from the
	// changelog on every restart; rocksdb persists the store under spring.kafka.streams.state-dir.
	@Pattern(regexp = "memory|rocksdb", message = "processor.store-type must be 'memory' or 'rocksdb'")
	private String storeType = "memory";

	public String getStoreType() {
		return storeType;
	}

	public void setStoreType(String storeType) {
		this.storeType = storeType;
	}
}

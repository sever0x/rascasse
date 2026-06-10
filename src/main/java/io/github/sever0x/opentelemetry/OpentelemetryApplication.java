package io.github.sever0x.opentelemetry;

import io.github.sever0x.opentelemetry.data.loader.ApiDataLoader;
import io.github.sever0x.opentelemetry.data.storage.properties.IngestionProperties;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(IngestionProperties.class)
public class OpentelemetryApplication implements CommandLineRunner {

	private final ApiDataLoader loader;

	public OpentelemetryApplication(ApiDataLoader loader) {
		this.loader = loader;
	}

	static void main(String[] args) {
		SpringApplication.run(OpentelemetryApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		loader.load();
	}
}

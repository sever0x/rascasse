package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(ReplayProperties.class)
public class ReplayApplication implements CommandLineRunner {

	private final Reader reader;

	public ReplayApplication(Reader reader) {
		this.reader = reader;
	}

	public static void main(String[] args) {
		SpringApplication.run(ReplayApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		reader.read();
	}
}

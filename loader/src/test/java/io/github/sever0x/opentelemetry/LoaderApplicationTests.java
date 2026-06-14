package io.github.sever0x.opentelemetry;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

// loader.autorun=false keeps the ingestion CommandLineRunner from firing (and hitting the network)
// while we only verify the context wires up.
@SpringBootTest(properties = "loader.autorun=false")
class LoaderApplicationTests {

	@Test
	void contextLoads() {
	}

}

package io.github.sever0x.rascasse.data.loader;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

/** The clock that decides which sessions are over, as a bean, so a test can put the run at any moment. */
@Configuration
public class LoaderClockConfig {

	@Bean
	public Clock clock() {
		return Clock.systemUTC();
	}
}

package io.github.sever0x.opentelemetry;

import io.github.sever0x.opentelemetry.loader.api.ApiRetriever;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OpentelemetryApplication implements CommandLineRunner {

	private final ApiRetriever apiRetriever;

	public OpentelemetryApplication(ApiRetriever apiRetriever) {
		this.apiRetriever = apiRetriever;
	}

	static void main(String[] args) {
		SpringApplication.run(OpentelemetryApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		var meetings = apiRetriever.getMeetings();
		meetings.forEach(meeting -> {
			System.out.println("Sessions for " + meeting.meetingName() + ": ");
			System.out.println(apiRetriever.getSessionsByMeeting(meeting.meetingKey()));
		});
	}
}

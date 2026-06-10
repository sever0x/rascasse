package io.github.sever0x.opentelemetry.data.storage;

import io.github.sever0x.opentelemetry.data.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.data.loader.api.model.Session;
import org.springframework.stereotype.Component;

@Component
public class StorageKeyBuilder {

	private static final String JSONL_GZ = ".jsonl.gz";

	// year=2023/meeting=1219_singapore/session=9165_race
	public String sessionPrefix(Meeting meeting, Session session) {
		String sessionSlug = slug(session.sessionName());
		String meetingSlug = slug(meeting.meetingName());
		return "year=%d/meeting=%d_%s/session=%d_%s".formatted(meeting.year(), meeting.meetingKey(), meetingSlug, session.sessionKey(), sessionSlug);
	}

	// year=.../session=.../drivers.jsonl.gz
	public String simpleKey(Meeting meeting, Session session, String endpoint) {
		return sessionPrefix(meeting, session) + "/" + endpoint + JSONL_GZ;
	}

	// year=.../session=.../car_data/part-000.jsonl.gz
	public String partKey(Meeting meeting, Session session, String dir, int partIndex) {
		return sessionPrefix(meeting, session) + "/" + dir + "/part-%03d".formatted(partIndex) + JSONL_GZ;
	}

	// year=.../session=.../_manifest.json
	public String manifestKey(Meeting meeting, Session session) {
		return sessionPrefix(meeting, session) + "/_manifest.json";
	}

	// year=.../session=.../.lock
	public String lockKey(Meeting meeting, Session session) {
		return sessionPrefix(meeting, session) + "/.lock";
	}

	private String slug(String value) {
		return value.toLowerCase().replaceAll("[^a-z0-9]+", "_").replaceAll("_+$", "");
	}
}

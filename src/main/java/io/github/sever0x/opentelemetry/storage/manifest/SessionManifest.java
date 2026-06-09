package io.github.sever0x.opentelemetry.storage.manifest;

import java.util.List;

public record SessionManifest(
		int year,
		int meetingKey,
		int sessionKey,
		String sessionType,
		String fetchedAt,
		List<FileEntry> files
) {
	public record FileEntry(
			String key,
			long recordCount,
			long sizeBytes
	) {}
}

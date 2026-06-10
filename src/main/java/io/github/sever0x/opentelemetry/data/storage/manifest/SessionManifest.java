package io.github.sever0x.opentelemetry.data.storage.manifest;

import java.util.List;

public record SessionManifest(
		int year,
		long meetingKey,
		long sessionKey,
		String sessionType,
		String fetchedAt,
		boolean complete,
		List<FileEntry> files
) {
	public record FileEntry(
			String key,
			long recordCount,
			long sizeBytes
	) {}
}

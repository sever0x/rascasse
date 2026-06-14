package io.github.sever0x.opentelemetry.data.storage;

/**
 * Source-agnostic identity of a session within a {@link MeetingCoordinates meeting} for archive
 * key building. Lets {@link StorageKeyBuilder} live in {@code common} without depending on the
 * loader's OpenF1 models.
 */
public record SessionCoordinates(
		MeetingCoordinates meeting,
		long sessionKey,
		String sessionName
) {}
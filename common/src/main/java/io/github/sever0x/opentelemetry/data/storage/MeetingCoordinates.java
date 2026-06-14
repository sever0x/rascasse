package io.github.sever0x.opentelemetry.data.storage;

/**
 * Source-agnostic identity of a meeting (Grand Prix weekend) for archive key building.
 * Decouples {@link StorageKeyBuilder} from any loader-specific DTO: callers adapt their own
 * model (e.g. the loader's OpenF1 {@code Meeting}) into these primitives.
 */
public record MeetingCoordinates(
		int year,
		long meetingKey,
		String meetingName
) {}
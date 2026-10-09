package io.github.sever0x.opentelemetry.event;

/**
 * The flag that covers the whole track, folded from race control. {@code YELLOW} and
 * {@code DOUBLE_YELLOW} mean at least one sector shows that flag; {@link SessionState#yellowSectors()}
 * says which.
 */
public enum TrackFlag {
	GREEN,
	YELLOW,
	DOUBLE_YELLOW,
	SC,
	VSC,
	VSC_ENDING,
	RED,
	CHEQUERED
}

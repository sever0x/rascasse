package io.github.sever0x.opentelemetry.event;

/** The best time of one sector (1 to 3) and who set it. Time as text ({@code ss.mmm}). */
public record BestSector(int sector, int driverNumber, String time) {
}

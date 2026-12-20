package io.github.sever0x.rascasse.event;

/** A best lap: who set it, on which lap, and its time as text ({@code m:ss.mmm}). */
public record BestLap(int driverNumber, int lapNumber, String time) {
}

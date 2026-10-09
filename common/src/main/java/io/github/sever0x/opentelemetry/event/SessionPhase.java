package io.github.sever0x.opentelemetry.event;

/** Where the session stands by race control's session status: not started, running, halted or over. */
public enum SessionPhase {
	NOT_STARTED,
	STARTED,
	ABORTED,
	FINISHED
}

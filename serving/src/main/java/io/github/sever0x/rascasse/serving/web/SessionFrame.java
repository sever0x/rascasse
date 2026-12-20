package io.github.sever0x.rascasse.serving.web;

import io.github.sever0x.rascasse.event.SessionState;

/** The newest session state one tick saw for one session. */
public record SessionFrame(long seq, SessionState state) {
}

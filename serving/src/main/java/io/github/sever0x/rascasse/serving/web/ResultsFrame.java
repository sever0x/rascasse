package io.github.sever0x.rascasse.serving.web;

import io.github.sever0x.rascasse.event.SessionResults;

/** The newest results one tick saw for one session. */
public record ResultsFrame(long seq, SessionResults results) {
}

# Commit Message Generation Instructions

## Core Principle

A commit message describes **only what actually changed in the code**, based on the diff. No assumptions about intent, purpose, or effect unless directly confirmed by the code itself.

## Algorithm

1. Analyze the diff line by line: which files, functions, classes, configs are affected.
2. Identify the **concrete action**: what was added, removed, renamed, replaced.
3. Write the message based on that action — no interpretation.
4. If the change has no effect on system behavior (formatting, imports, comments, 1:1 renames without logic changes, no-op refactors), explicitly state that in the message (see section below).

## Forbidden

Do not use abstract/marketing phrasing unless it is backed by measurements or explicit logic in the diff:

- "for performance improvement" / "performance improvement"
- "optimized" / "optimization"
- "improved readability"
- "increased reliability"
- "improved UX"
- "refactoring" — without specifying what actually changed
- any phrasing that describes an *effect* rather than an *action*

These words are only allowed when the code directly supports them (e.g., a cache was added with a specific TTL, a DB index was added, a benchmark with before/after numbers was added).

## What to Write Instead

Describe the concrete technical action:

- Wrong: "Optimized request handling"
- Correct: "Added Redis caching for `getUserById` results with a 5-minute TTL"

- Wrong: "Improved code structure"
- Correct: "Split `OrderService` into `OrderValidator` and `OrderProcessor`"

## Changes With No Functional Effect

If the diff doesn't change system behavior (formatting, import order, comments, renames without logic changes, removal of dead code, README/config edits with no build impact), the message must state this directly, without artificially inflating its significance:

- `chore: reformatted OrderService, no behavior change`
- `refactor: renamed variable res → response, no logic change`
- `chore: removed unused import in UserController`
- `docs: fixed typo in README, no code impact`

## Message Format

The commit message must be **a single line**, no body, no multiple paragraphs:

```
<type>: <short description of the concrete action>
```

Types: `feat`, `fix`, `refactor`, `chore`, `docs`, `test`, `style`, `build`, `ci`.

Rules for the single line:
- One sentence, one concrete action.
- No intros, no conclusions, no evaluative words ("important", "significantly", "substantially").
- If the diff touches several unrelated things, pick the most significant one for the subject line — do not try to cram everything into one sentence and do not summarize with a vague phrase.

## Self-Check Before Committing

- Is every word in the message backed by a specific line in the diff?
- Are there any words describing effect/purpose rather than action?
- If the change doesn't affect behavior, is that stated explicitly?
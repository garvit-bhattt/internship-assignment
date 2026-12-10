# AI Usage Disclosure

AI tools are allowed. We want to know **how** you used them, because using them well is a
skill. Honest answers are never held against you. Discovering undisclosed use is.

## Tools used
- **ChatGPT**: to understand the problem statement and to discuss the architecture.
- **Claude (Claude Code)**: to draft the code base, the tests, and the `SUBMISSION.md` draft.

## What I used them for
- **ChatGPT:** reading the assignment and glossary, understanding what a campaign, a calling
  window, DND and a webhook are, and what each assignment (A and B) asks for.
- **Claude, code:** drafted the dispatcher (`solution/dispatcher/`), the crash-test script
  (`solution/scripts/chaos_run.py`) and the test suite.
- **Claude, tests:** I decided *what* had to be tested (scheduling maths with a fake clock,
  every rule R1-R9, crash and duplicate cases, two dispatchers, unseen seeds, kill -9); Claude
  wrote the test code.

## What I wrote or decided myself
- Chose Assignment B and decided the architecture by discussing it with ChatGPT: I worked out
  the approach and the edge cases it had to cover. I then took it to Claude, which proposed the
  concrete write-ahead-intent design on SQLite. I went through that design until I could explain
  each part, drew my own architecture diagram, and corrected the gaps I saw in the first drafts.
- Decided which extra cases to cover (two dispatchers, callback lateness, unseen seeds, kills
  during startup, clean-clone runs, running from another directory) and what the tests had to
  prove.
- Decided what to add to the written description of the architecture.
- Decided what the tests should cover and reviewed the results.
- Reviewed the code after it was written (see below).
- Wrote the final `SUBMISSION.md` content and this file.

## Where the AI was wrong or unhelpful
- **A feature that did nothing.** Claude added a "lookahead" that held tenant slots for
  callbacks due soon, to cut callback lateness. We measured it over 10 seeds and 5 settings:
  zero effect. The cause was that callbacks were blocked by other callbacks (a capacity limit),
  not by retries or fresh leads. We removed the feature and kept only the measurement.
- **A bad window margin.** The first closing-margin rule (60 s at 1200x) pushed a callback due
  in the last minute of the window to the next day. Found while checking lateness numbers;
  fixed by capping the margin below 60 s and adding a regression test.
- **A crash-test livelock.** Injected crash points set too low (e.g. crash on the 4th intent)
  made the process crash on every restart before making progress. Fixed by using larger
  thresholds.
## How I verified AI-generated code
- Read the code myself after Claude drafted it, focusing on the parts that decide correctness:
  `store.reserve()`, `results.apply_result()`, and the dial protocol in `engine.py` and
  `resolver.py`.
- 118 automated tests (`cd solution && python -m pytest`), including a full-system simulation
  with a fake carrier that enforces the rules and counts violations.
- Planted bugs on purpose (tenant limit ignored, retry delay dropped, 504 treated as "not
  placed", callbacks not prioritised, and others) to confirm the tests fail when the code is
  wrong.
- Ran the dispatcher against the real mock with `kill -9` at random times and at named crash
  points, with one and two dispatchers, at 600x, 1200x and 2400x. A run passes only if the
  provider reports `violation_count == 0` and `final_state.csv` matches `/admin/leads`.
- Ran from a clean copy on a second Python version, and from a different directory.

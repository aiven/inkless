---
name: inkless-vale
description: Lint the prose a change adds on inkless-owned paths with Vale and fix the alerts. Use after writing or editing docs, code comments, or Javadoc, and before committing or reporting a task as complete.
---

# Inkless prose lint

Run Vale on the prose this change adds and fix every alert before you commit.
The check enforces the Style section of AGENTS.md mechanically: the Google
package covers the developer-documentation style guide, and the ai-tells package
catches the fingerprints of AI-written text.

## Scope

The runner ([`.vale/inkless.py`]) limits alerts to:

- Files on inkless-OWNED paths, derived from the single-owner `@aiven/inkless`
  entries in `INKLESS_OWNERSHIP`. Upstream Kafka files and INTERLEAVED files are
  never checked. The runner also skips files that [`.gitattributes`] marks
  `linguist-generated=true`.
- Lines added relative to the merge base with `main`, so pre-existing prose
  doesn't surface.
- Markdown files plus comments in `.java`, `.scala`, `.py`, and `.sql` files.

License headers (AGPL and Apache) are exempt through `BlockIgnores` in
[`.vale.ini`]. Don't reword them.

Besides the Google and ai-tells packages, local `Inkless` rules check:

- `Inkless.BareIdentifier`: names that contain `_` or `.` outside backticks,
  such as `log_start_offset`, `NO_TIMESTAMP`, or `diskless.enable`.
- `Inkless.Contractions`: negations and `you are` without a contraction.
  Uppercase `MUST NOT` and `SHOULD NOT` keywords are exempt.
- `Inkless.Passive`: negated passive voice, such as `aren't measured`.
  `Google.Passive` covers only the plain form.

## Run it

```sh
make vale
```

The target syncs the Vale packages on first use and exits nonzero when
it finds an alert on an added line. Useful variants:

- `python3 .vale/inkless.py --base <ref>`: diff against a specific ref instead
  of the merge base with `main`.
- `python3 .vale/inkless.py --all`: audit every owned file in full, ignoring the
  diff.
- `python3 .vale/inkless.py --ai-attributed`: lint only the added lines that
  `git blame` attributes to an AI-attributed commit. The `Inkless Vale` workflow
  runs this mode on pull requests, so it doesn't hold human-written prose to
  these rules.

## Fix alerts

- Reword the prose. Don't weaken [`.vale.ini`], turn off a rule, or add an inline
  skip comment.
- If Vale flags an existing Kafka or Inkless identifier, write it in backticks.
  Vale skips code spans.
- If a backticked term still alerts, add it to
  [`.vale/styles/config/vocabularies/Inkless/accept.txt`] and mention the addition
  in the PR body.
- Rerun `make vale` until the run is clean.

[`.vale/inkless.py`]: ../../../.vale/inkless.py
[`.gitattributes`]: ../../../.gitattributes
[`.vale.ini`]: ../../../.vale.ini
[`.vale/styles/config/vocabularies/Inkless/accept.txt`]: ../../../.vale/styles/config/vocabularies/Inkless/accept.txt

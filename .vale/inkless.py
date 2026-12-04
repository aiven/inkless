#!/usr/bin/env python3
"""Vale wrapper for inkless-owned files.

Supported modes:
  - Lint everything in full (--all)
  - Lint only changed lines, compared to an optional base (--base <ref>)
  - Lint only changed lines from AI-attributed commits (--ai-attributed)

Usage:
  inkless.py [--base <ref>] [--ai-attributed] [--all]
"""

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Iterable
from typing import Final, TypedDict

OWNER: Final = "@aiven/inkless"
VALE_ALERTS_FOUND_EXIT_CODE: Final = 1
AI_AGENT_EMAILS: Final = (
    "noreply@anthropic.com",
    "cursoragent@cursor.com",
    "copilot@users.noreply.github.com",
)
BLAME_HEADER: Final = re.compile(r"^([0-9a-f]{40}) \d+ (\d+)")
EXCLUDE_GENERATED: Final = ":(exclude,attr:linguist-generated=true)"
SQL_AS_EXT: Final = ".lua"
# [text](url), [text][label], and [text]: the forms that wrap text in a Markdown link.
MARKDOWN_LINK: Final = re.compile(r"\[([^\]]*)\](?:\([^)]*\)|\[[^\]]*\])?")
LINK_DEFINITION: Final = re.compile(r"^\s*\[[^\]]+\]:\s+\S+\s*$")


class Alert(TypedDict, total=False):
    Check: str
    Line: int
    Message: str
    Severity: str
    Span: list[int]


def _run(cmd: str, *args: str, stdin: str | None = None) -> str:
    result = subprocess.run(
        [cmd, *args], input=stdin, capture_output=True, text=True, check=True
    )
    return result.stdout


def git(*args: str) -> str:
    return _run("git", *args)


def vale(*args: str, stdin: str | None = None) -> str:
    return _run("vale", *args, stdin=stdin)


def owned_pathspecs() -> list[str]:
    pathspecs = []
    with open("INKLESS_OWNERSHIP", encoding="utf-8") as manifest:
        for line in manifest:
            fields = line.split("#", 1)[0].split()
            if len(fields) == 2 and fields[1] == OWNER:
                pathspecs.append(":(glob)" + fields[0])
    if not pathspecs:
        sys.exit("No OWNED entries found in INKLESS_OWNERSHIP")
    return [*pathspecs, EXCLUDE_GENERATED]


def resolve_base(base_arg: str | None) -> str:
    candidates = [base_arg] if base_arg else ["origin/main", "main"]
    for ref in candidates:
        try:
            return git("merge-base", "HEAD", ref).strip()
        except subprocess.CalledProcessError:
            continue

    # merge-base fails on shallow clones
    # fall back to the ref itself
    if base_arg:
        try:
            return git("rev-parse", "--verify", f"{base_arg}^{{commit}}").strip()
        except subprocess.CalledProcessError:
            sys.exit(f"--base {base_arg!r} doesn't resolve to a commit")
    sys.exit("Cannot resolve a base ref; pass one with --base")


def drop_symlinks(paths: Iterable[str]) -> list[str]:
    return [path for path in paths if os.path.isfile(path) and not os.path.islink(path)]


def changed_files(base: str, pathspecs: list[str]) -> list[str]:
    tracked = git(
        "diff",
        "--name-only",
        "--diff-filter=d",
        base,
        "--",
        *pathspecs,
    ).splitlines()
    untracked = git(
        "ls-files",
        "--others",
        "--exclude-standard",
        "--",
        *pathspecs,
    ).splitlines()
    files = sorted(set(tracked) | set(untracked))
    return drop_symlinks(files)


def added_lines(base: str, path: str) -> set[int] | None:
    if not git("ls-files", "--", path).strip():
        return None

    lines: set[int] = set()
    diff = git(
        "diff",
        "--no-ext-diff",
        "--no-color",
        "-U0",
        base,
        "--",
        path,
    )
    removed: set[str] = set()
    candidates: dict[int, str] = {}
    lineno = 0
    for line in diff.splitlines():
        if line.startswith("@@"):
            added = line.split()[2]  # "+start[,count]"
            lineno = int(added.lstrip("+").partition(",")[0])
        elif line.startswith("-") and not line.startswith("---"):
            removed.add(strip_links(line[1:]))
        elif line.startswith("+") and not line.startswith("+++"):
            if not LINK_DEFINITION.match(line[1:]):
                candidates[lineno] = line[1:]
            lineno += 1
    # Vale skips a line that only gained link markup: its prose already existed.
    for lineno, text in candidates.items():
        if not path.endswith(".md") or strip_links(text) not in removed:
            lines.add(lineno)
    return lines


def strip_links(line: str) -> str:
    return MARKDOWN_LINK.sub(r"\1", line)


def commits_matching(base: str, *filters: str) -> set[str]:
    log = git(
        "log",
        "--format=%H",
        "--extended-regexp",
        "--regexp-ignore-case",
        *filters,
        f"{base}..HEAD",
    )
    return set(log.split())


def ai_attributed_commits(base: str) -> set[str]:
    emails = [re.escape(email) for email in AI_AGENT_EMAILS]
    authored = commits_matching(base, *(f"--author={email}" for email in emails))
    co_authored = commits_matching(
        base, *(f"--grep=^Co-authored-by:.*{email}" for email in emails)
    )
    assisted = commits_matching(base, "--grep=^Assisted-by:")
    return authored | co_authored | assisted


def lines_from_commits(base: str, path: str, commits: set[str]) -> set[int]:
    blame = git("blame", "--porcelain", f"{base}..HEAD", "--", path)
    lines: set[int] = set()
    for line in blame.splitlines():
        header = BLAME_HEADER.match(line)
        if header and header.group(1) in commits:
            lines.add(int(header.group(2)))
    return lines


def ai_attributed_lines(
    base: str,
    files: list[str],
    commits: set[str],
) -> dict[str, set[int] | None]:
    lines_by_file: dict[str, set[int] | None] = {}
    for path in files:
        new_lines = added_lines(base, path)
        if not new_lines:
            continue
        ai_lines = new_lines & lines_from_commits(base, path, commits)
        if ai_lines:
            lines_by_file[path] = ai_lines
    return lines_by_file


def vale_alerts(*args: str, stdin: str | None = None) -> dict[str, list[Alert]]:
    try:
        output = vale("--output=JSON", *args, stdin=stdin)
    except subprocess.CalledProcessError as error:
        if error.returncode != VALE_ALERTS_FOUND_EXIT_CODE:
            sys.exit(f"vale failed:\n{error.stderr}")
        output = error.stdout

    if not output.strip():
        sys.exit("vale produced no output")

    alerts: dict[str, list[Alert]] = json.loads(output)
    return alerts


def run_vale(files: list[str]) -> dict[str, list[Alert]]:
    sql_files = [path for path in files if path.endswith(".sql")]
    other_files = [path for path in files if not path.endswith(".sql")]

    alerts = vale_alerts(*other_files) if other_files else {}
    for path in sql_files:
        with open(path, encoding="utf-8") as sql:
            stdin_alerts = vale_alerts(f"--ext={SQL_AS_EXT}", stdin=sql.read())
        alerts[path] = [
            alert for file_alerts in stdin_alerts.values() for alert in file_alerts
        ]
    return alerts


def report(path: str, alert: Alert) -> None:
    line, col = alert["Line"], alert["Span"][0]
    severity, check, msg = alert["Severity"], alert["Check"], alert["Message"]
    print(f"{path}:{line}:{col} {severity} [{check}] {msg}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument(
        "--base",
        help="base ref to diff against",
    )
    scope.add_argument(
        "--all",
        action="store_true",
        help="lint all owned files in full",
    )
    parser.add_argument(
        "--ai-attributed",
        action="store_true",
        help="lint only added lines from commits attributed to an AI agent",
    )
    args = parser.parse_args()
    if args.all and args.ai_attributed:
        parser.error("--ai-attributed requires diff mode, not --all")

    pathspecs = owned_pathspecs()
    base: str | None
    if args.all:
        git_ls_files = git("ls-files", "--", *pathspecs).splitlines()
        base, files = None, drop_symlinks(git_ls_files)
    else:
        base = resolve_base(args.base)
        files = changed_files(base, pathspecs)

    lines_by_file: dict[str, set[int] | None]
    if base is None:
        lines_by_file = dict.fromkeys(files)
    elif args.ai_attributed:
        commits = ai_attributed_commits(base)
        if not commits:
            print(f"No AI-attributed commits since {base[:10]}; nothing to lint.")
            return 0
        lines_by_file = ai_attributed_lines(base, files, commits)
    else:
        lines_by_file = {path: added_lines(base, path) for path in files}

    if not lines_by_file:
        print("No changed inkless-owned prose to lint.")
        return 0

    count = 0
    for path, alerts in run_vale(list(lines_by_file)).items():
        new_lines = lines_by_file[path]
        for alert in alerts:
            if new_lines is None or alert["Line"] in new_lines:
                report(path, alert)
                count += 1

    if count:
        print(f"\n{count} Vale alert(s) on added lines. Fix them before committing.")
        return 1

    print(f"Vale: no alerts on added lines across {len(lines_by_file)} file(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())

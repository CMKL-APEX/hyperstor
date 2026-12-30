#!/usr/bin/env python3
"""Checks the agent skills (.claude/skills/*/SKILL.md) against the
repository, so that they don't drift from what they describe.

- The front matter has `name`, the directory's own, and a `description`.
- In code (`spans` and fenced blocks), a command that starts with one of
  our binaries names a command and options that its reference page's
  usage line has. Those lines are the binaries' own
  (scripts/cli-docs-check.py), so nothing needs building.
- A path in a code span exists, and so does a crate.

Usage: scripts/skills-check.py
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SKILLS = ROOT / ".claude" / "skills"
DOCS = ROOT / "docs" / "public" / "src"
REFERENCE = DOCS / "reference"
OPTION = re.compile(r"(?<![\w-])--[a-z][a-z0-9-]*")
PATH = re.compile(r"[\w./*-]+\.(?:md|rs|py|sh|toml|yml|proto|txt)")
# Where a bare file name in a skill may be.
PLACES = [ROOT, ROOT / "spec", DOCS, DOCS / "admin-guide"]


def usage(binary):
    """A binary's usage line, from its reference page."""
    text = (REFERENCE / f"{binary}.md").read_text()
    m = re.search(rf"^usage: {re.escape(binary)} .*$", text, re.M)
    if not m:
        sys.exit(f"skills-check: no usage line in reference/{binary}.md")
    return m.group(0)


def hsctl_commands(line):
    # `[options] status|nodes|...|auth login [--wait SECS] ...`: the list
    # is the longest run of words joined by bars.
    runs = re.findall(r"[a-z0-9][a-z0-9 -]*(?:\|[a-z0-9][a-z0-9 -]*)+", line)
    return {c.strip() for c in max(runs, key=len).split("|")}


def table_commands(binary):
    """The first word of each command in the reference page's table."""
    text = (REFERENCE / f"{binary}.md").read_text()
    return set(re.findall(r"^\| `([a-z][a-z-]*)", text, re.M))


USAGE = {b: usage(b) for b in ("hsctl", "hsfs", "hyperstor-install")}
COMMANDS = {
    "hsctl": hsctl_commands(USAGE["hsctl"]) | {"help"},
    "hsfs": table_commands("hsfs"),
    "hyperstor-install": set(
        USAGE["hyperstor-install"].split()[2].split("|")
    ),
}


def words(rest):
    """The command's words: options and their values before it left out."""
    out, skip = [], False
    for w in rest.split():
        if w.startswith("--"):
            if out:
                break
            skip = w not in ("--json",)
        elif skip:
            skip = False
        elif re.fullmatch(r"[a-z0-9][a-z0-9-]*", w):
            out.append(w)
        else:
            break
    return out


def commands(code):
    """(binary, the rest) for each of our commands in a piece of code."""
    for line in code.splitlines():
        line = line.split(" #")[0]
        for part in re.split(r"[;|&]+", line):
            m = re.match(r"\s*(?:sudo )?(?:\S*/)?(hsctl|hsfs|hyperstor-install)\s+(\S.*)", part)
            if m:
                yield m.group(1), m.group(2)


def check(path):
    errors = []
    text = path.read_text()
    m = re.match(r"---\n(.*?)\n---\n", text, re.S)
    front = dict(re.findall(r"^(\w+): *(.*)$", m.group(1), re.M)) if m else {}
    if front.get("name") != path.parent.name:
        errors.append(f"front matter's name isn't {path.parent.name}")
    if not front.get("description"):
        errors.append("front matter has no description")
    elif len(front["description"]) > 1024:
        errors.append("the description is over 1024 characters")
    fences = re.findall(r"^```.*?\n(.*?)^```", text, re.M | re.S)
    prose = re.sub(r"^```.*?^```", "", text, flags=re.M | re.S)
    # A span may be broken over two lines.
    spans = [" ".join(s.split()) for s in re.findall(r"`([^`]+)`", prose)]
    # A command continued on the next line is one.
    fences = [re.sub(r"\\\n\s*", " ", f) for f in fences]
    for code in fences + spans:
        for binary, rest in commands(code):
            w = words(rest)
            known = COMMANDS[binary]
            if w and not any(" ".join(w[:n]) in known for n in (3, 2, 1)):
                errors.append(f"{binary} has no command `{' '.join(w[:2])}`")
            for o in OPTION.findall(rest):
                if o not in OPTION.findall(USAGE[binary]):
                    errors.append(f"{binary} has no option {o}")
    for span in spans:
        if PATH.fullmatch(span) and "*" not in span:
            if not any((p / span).exists() for p in PLACES) and not any(
                ROOT.glob(f"crates/*/src/{span}")
            ):
                errors.append(f"no file {span}")
        if re.fullmatch(r"hyperstor-[a-z0-9]+", span):
            if not (ROOT / "crates" / span).is_dir() and not (SKILLS / span).is_dir():
                errors.append(f"no crate or skill {span}")
    return errors


def main():
    found = sorted(SKILLS.glob("*/SKILL.md"))
    count = 0
    for path in found:
        for e in dict.fromkeys(check(path)):
            print(f"{path.relative_to(ROOT)}: {e}")
            count += 1
    print(f"skills-check: {len(found)} skills, {count} error(s)")
    sys.exit(bool(count) or not found)


if __name__ == "__main__":
    main()

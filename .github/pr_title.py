#!/usr/bin/env python3
"""A pull request's title is its commit message on main (.github/workflows/cla.yml): checks TITLE from the environment."""
import os
import re
import sys

TYPES = ("feat", "fix", "docs", "test", "refactor", "perf", "build", "ci", "chore", "revert")
AREAS = ("cli", "server", "relay", "edge", "helper", "shared", "console", "admin", "ui", "app", "marketing", "status", "docs", "db",
         "release", "deps")
LIMIT = 72
FORM = re.compile(rf"({'|'.join(TYPES)})(\(({'|'.join(AREAS)})\))?!?: (?P<what>\S(.*\S)?)")


def problem(title, author=""):
    """What is wrong with the title, or "" when nothing is."""
    found = FORM.fullmatch(title)
    if not found:
        return "it is not `type(area): what changes`"
    if found["what"][0].isupper():
        return "what changes starts with a capital letter"
    if title.endswith("."):
        return "it ends with a full stop"
    # the update bot's titles carry package names, as long as they are
    if len(title) > LIMIT and author != "renovate[bot]":
        return f"it is {len(title)} characters, at most {LIMIT} are allowed"
    return ""


if __name__ == "__main__":
    wrong = problem(os.environ.get("TITLE", ""), os.environ.get("AUTHOR", ""))
    if wrong:
        # The title itself is not printed: a line of it could be read as a workflow command.
        print(f"::error::The title of this pull request: {wrong}. Write it as `type(area): what changes`, for example "
              "`fix(edge): keep tunnels alive after a reconnect`. CONTRIBUTING.md lists the types and areas. "
              "Editing the title runs this check again.")
        sys.exit(1)

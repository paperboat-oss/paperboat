"""The form of a pull request's title (.github/pr_title.py), which is the commit message on main."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / ".github"))
import pr_title


class TitleTest(unittest.TestCase):
    def test_form(self):
        for title in ("fix(edge): keep tunnels alive after a reconnect", "docs: say how to run one test", "feat(cli)!: drop pb sync",
                      "chore(deps): update GitHub Actions", "fix: " + "a" * 67):
            self.assertEqual(pr_title.problem(title), "", title)
        for title in ("", "edge: keep tunnels alive", "Fix(edge): keep tunnels", "fix(tunnels): keep them", "fix(): keep them",
                      "fix(edge):keep them", "fix(edge):  keep them", "fix(edge): Keep them", "fix(edge): keep them.",
                      "fix(edge): keep them ", "fix(edge)!!: keep them", "fix(edge): keep\nthem", "fix: " + "a" * 68):
            self.assertNotEqual(pr_title.problem(title), "", repr(title))

    def test_only_the_update_bot_may_be_long(self):
        title = "fix(deps): update module " + "a" * 60
        self.assertEqual(pr_title.problem(title, "renovate[bot]"), "")
        self.assertNotEqual(pr_title.problem(title, "somebody"), "")

    def test_the_error_does_not_repeat_the_title(self):
        result = subprocess.run([sys.executable, str(ROOT / ".github/pr_title.py")], env={**os.environ, "TITLE": "x\n::stop-commands::y"},
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("stop-commands", result.stdout + result.stderr)
        self.assertIn("fix(edge): keep tunnels alive after a reconnect", result.stdout)

    def test_the_title_is_checked_and_becomes_the_commit(self):
        workflow = (ROOT / ".github/workflows/cla.yml").read_text()
        self.assertIn("TITLE: ${{ github.event.pull_request.title }}", workflow)
        self.assertEqual(workflow.count("github.event.pull_request.title"), 1)  # never in the shell text
        self.assertIn("edited", workflow)
        rules = {r["type"]: r.get("parameters") for r in json.loads((ROOT / ".github/rulesets/main.json").read_text())["rules"]}
        self.assertEqual(rules["pull_request"]["allowed_merge_methods"], ["squash"])
        self.assertEqual(rules["merge_queue"]["merge_method"], "SQUASH")


if __name__ == "__main__":
    unittest.main()

"""Every script of this repository that a workflow names exists: most release steps run only in a release."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = re.compile(r"(?<![\w./\\-])(?:\.{1,2}[/\\])*((?:tools|cli|app|server|console|helper|e2e|status|\.github)[/\\][\w./\\-]+\.(?:py|sh|ps1|mjs))\b")


class WorkflowPaths(unittest.TestCase):
    def test_scripts_exist(self):
        seen, missing = 0, []
        for file in [*ROOT.glob(".github/workflows/*.yml"), *ROOT.glob(".github/actions/*/action.yml"), ROOT / ".circleci/config.yml"]:
            for number, line in enumerate(file.read_text().splitlines(), 1):
                if line.lstrip().startswith("#"):
                    continue
                for name in SCRIPT.findall(line):
                    seen += 1
                    path = name.replace("\\", "/")
                    if not any((ROOT / folder / path).is_file() for folder in ("", "cli", "app", "server", "console")):
                        missing.append(f"{file.relative_to(ROOT)}:{number}: {name}")
        self.assertGreater(seen, 20)
        self.assertEqual(missing, [])


if __name__ == "__main__":
    unittest.main()

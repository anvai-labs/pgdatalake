"""Keep the operator index and the setting combinations in sync with the C registrations."""
from collections import Counter
from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src/backend/access/lakehouse"
MODULES = ROOT / "specs/lakehouse/modules"


class SettingsCoverage(unittest.TestCase):
    def test_operator_coverage(self):
        # All packages register their settings from this shared source tree.
        # Match the literal registration convention, including guarded calls.
        names = []
        switches = []
        for path in sorted(SOURCE.rglob("*.c")):
            text = path.read_text()
            calls = re.findall(r'\bDefineCustom\w+Variable\s*\(', text)
            keys = re.findall(r'\bDefineCustom\w+Variable\s*\(\s*"lakehouse\.([a-z0-9_]+)"', text)
            self.assertEqual(len(keys), len(calls), path.name)
            names.extend(keys)
            switches.extend(re.findall(r'\bDefineCustomBoolVariable\s*\(\s*"lakehouse\.([a-z0-9_]+)"', text))
        self.assertEqual(len(names), len(set(names)))
        self.assertIn("cache_max_bytes_kb", names)
        self.assertNotIn("cache_max_bytes_kb", switches)
        self.assertNotIn("cache_enabled", names)
        self.assertNotIn("cache_max_bytes", names)
        names.remove("debug_publish_batch_files")  # test-only, GUC_NO_SHOW_ALL
        reference = (MODULES / "02i-settings-reference.md").read_text()
        rows = reference.split("## Start with the observed symptom")[0]
        self.assertCountEqual(re.findall(r"^\| `([a-z0-9_]+)` \|", rows, re.M), names)
        self.assertIn(f"The {len(names)} settings", reference)
        guide = (MODULES / "02j-settings-guide.md").read_text()
        guide, marker, audit = guide.partition("## Can a number replace a switch?")
        self.assertTrue(marker)
        audit = audit.split("\n## ", 1)[0]
        rows = re.findall(r"^\| ([^|\n]+) \|", audit, re.M)
        self.assertCountEqual(re.findall(r"`([a-z0-9_]+)`", " ".join(rows)), switches)
        owners = Counter()
        for cell in re.findall(r"^\| ([^|\n]+) \|", guide, re.M):
            owners.update(re.findall(r"`([a-z0-9_]+)`", cell))
        self.assertEqual(owners, Counter(names), "Give each setting one primary guide row")


if __name__ == "__main__":
    unittest.main()

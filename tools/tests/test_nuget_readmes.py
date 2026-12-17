"""tools/check_nuget_readmes.py: the real READMEs pass, and each way a README can be incomplete is rejected."""
import tempfile
import unittest
from pathlib import Path

from tools import check_nuget_readmes as check

BODY = " ".join(["word"] * 160)


def project(root: Path, name: str, readme: str | None):
    d = root / name
    d.mkdir()
    (d / f"{name}.csproj").write_text("<Project><PropertyGroup><IsPackable>true</IsPackable></PropertyGroup></Project>")
    if readme is not None:
        (d / "README.md").write_text(readme)


class NugetReadmeTests(unittest.TestCase):
    def test_every_real_package_readme_passes(self):
        self.assertEqual(check.problems(), [])

    def test_each_missing_part_is_rejected(self):
        good = f"# P.Good\n\n## Requirements\n\nx\n\n## Install\n\n{BODY}\n"
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            project(root, "P.Good", good)
            project(root, "P.NoRequirements", good.replace("## Requirements", "## Needs").replace("P.Good", "P.NoRequirements"))
            project(root, "P.NoInstall", good.replace("## Install", "## Setup").replace("P.Good", "P.NoInstall"))
            project(root, "P.Short", "# P.Short\n## Requirements\n## Install\nshort")
            project(root, "P.NoReadme", None)
            project(root, "P.NoName", good.replace("P.Good", "another package"))
            project(root, "P.Subheading", good.replace("## Requirements", "### Requirements").replace("P.Good", "P.Subheading"))
            self.assertEqual(sorted(check.problems(root)), ["P.NoInstall", "P.NoName", "P.NoReadme", "P.NoRequirements", "P.Short", "P.Subheading"])


if __name__ == "__main__":
    unittest.main()

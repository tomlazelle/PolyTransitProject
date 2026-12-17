#!/usr/bin/env python3
"""Fail when a packable .NET project has no README.md (it is the package page on nuget.org)."""
import pathlib, re, sys

root = pathlib.Path(__file__).resolve().parent.parent / "dotnet" / "src"
bad = []
for proj in sorted(root.glob("*/*.csproj")):
    if not re.search(r"<IsPackable>\s*true\s*</IsPackable>", proj.read_text(encoding="utf-8-sig")):
        continue
    readme = proj.parent / "README.md"
    text = readme.read_text(encoding="utf-8") if readme.is_file() else ""
    if len(text.split()) < 150 or "## Install" not in text or proj.parent.name not in text:
        bad.append(proj.parent.name)
if bad:
    print("Packable projects without a real README.md (at least 150 words, an Install section and the package id):", ", ".join(bad))
    sys.exit(1)
print("every packable project has a README.md")

#!/usr/bin/env python3
"""Fail when a packable .NET project has no real README.md (it is the package page on nuget.org)."""
import pathlib, re, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "dotnet" / "src"


def problems(root=ROOT):
    """Names of packable projects whose README is missing, too short, or lacks a Requirements or Install heading or the package id."""
    bad = []
    for proj in sorted(root.glob("*/*.csproj")):
        if not re.search(r"<IsPackable>\s*true\s*</IsPackable>", proj.read_text(encoding="utf-8-sig")):
            continue
        readme = proj.parent / "README.md"
        text = readme.read_text(encoding="utf-8") if readme.is_file() else ""
        has = lambda heading: re.search(rf"(?m)^## {heading}\s*$", text) is not None  # a real level-2 heading, not a substring or a fenced line
        if len(text.split()) < 150 or not has("Install") or not has("Requirements") or proj.parent.name not in text:
            bad.append(proj.parent.name)
    return bad


if __name__ == "__main__":
    bad = problems()
    if bad:
        print("Packable projects without a real README.md (at least 150 words, Requirements and Install sections and the package id):", ", ".join(bad))
        sys.exit(1)
    print("every packable project has a README.md")

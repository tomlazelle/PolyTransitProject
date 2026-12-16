#!/usr/bin/env python3
"""Fail unless the JUnit file holds at least one test whose name contains the given text and none of those was skipped, failed or errored.

A skipped test passes silently, so a live-cloud job uses this to refuse a run in which the real-cloud tests did not execute (.github/workflows/live-cloud.yml).
Usage: check-live-junit.py <junit.xml> <text in the test name>
"""
import sys
import xml.etree.ElementTree as ET

path, needle = sys.argv[1], sys.argv[2]
selected = [t for t in ET.parse(path).getroot().iter("testcase") if needle in (t.get("name") or "") or needle in (t.get("classname") or "")]
bad = [t.get("name") for t in selected if t.find("skipped") is not None or t.find("failure") is not None or t.find("error") is not None]
if not selected:
    sys.exit(f"::error::no test matching '{needle}' ran")
if bad:
    sys.exit("::error::live tests skipped or failed: " + "; ".join(bad))
print(f"{len(selected)} live test(s) executed and passed")

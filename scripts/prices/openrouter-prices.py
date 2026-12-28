#!/usr/bin/env python3
"""Write Agent Stats prices.toml from the public OpenRouter model price list.

Usage: openrouter-prices.py OUTPUT_PRICES_TOML [MODEL ...]

Each MODEL is an Agent Stats record model id (for example claude-opus-5-5,
gpt-6.2-sol, glm-5.4). It maps to an OpenRouter id by vendor prefix
(claude-* -> anthropic/, gpt-* -> openai/, glm-* -> z-ai/, deepseek-* ->
deepseek/, hy4* -> tencent/) with the last "-N-M" version written "N.M"
(claude-opus-5-5 -> anthropic/claude-opus-5.5). Without MODEL arguments a
built-in list is used. Unmatched models stay unpriced and are reported on
stderr. The file is replaced atomically and only when the content changed;
a failed fetch keeps the previous file (exit 1).
"""
import json
import os
import re
import sys
import tempfile
import urllib.request
from datetime import datetime, timezone

URL = "https://openrouter.ai/api/v1/models"
DEFAULT_MODELS = [
    "claude-fable-5-2", "claude-opus-5-6", "claude-sonnet-5-6", "claude-haiku-5-5",
    "claude-opus-5-5", "claude-sonnet-5-5",  # kept for the cost of earlier records
    "gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6-luna",
    "glm-5.4", "glm-5.3", "glm-5.3-flash", "deepseek-v4.1-flash", "hy4",
]
VENDORS = (("claude-", "anthropic/"), ("gpt-", "openai/"), ("glm-", "z-ai/"),
           ("deepseek-", "deepseek/"), ("hy4", "tencent/"))
FIELDS = (("prompt", "input"), ("completion", "output"),
          ("input_cache_read", "cache_read"), ("input_cache_write", "cache_write"))


def openrouter_id(model):
    """Maps a record model id to its OpenRouter id, or None for an unknown vendor."""
    for prefix, vendor in VENDORS:
        if model.startswith(prefix):
            # Anthropic ids write the version with a dot: claude-opus-5-5 -> claude-opus-5.5.
            name = re.sub(r"-(\d+)-(\d+)$", r"-\1.\2", model) if prefix == "claude-" else model
            return vendor + name
    return None


def render(models, catalog):
    """Returns the prices.toml text and the list of unpriced models."""
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    lines = ["# Generated from " + URL + " at " + stamp + "; do not edit by hand.",
             "# USD per 1,000,000 tokens (docs/task-records.md section 10).", "version = 1"]
    missing = []
    for model in models:
        entry = catalog.get(openrouter_id(model) or "")
        prices = (entry or {}).get("pricing") or {}
        values = []
        for source, target in FIELDS:
            raw = prices.get(source)
            try:
                value = float(raw) * 1_000_000 if raw is not None else None
            except (TypeError, ValueError):
                value = None
            if value is not None and value >= 0:
                values.append(f"{target} = {round(value, 6)}")
        if not any(item.startswith(("input ", "output ")) for item in values):
            missing.append(model)
            continue
        lines += ["", "[[model]]", f'model = "{model}"', f'# {openrouter_id(model)}'] + values
    return "\n".join(lines) + "\n", missing


def main():
    if len(sys.argv) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    output, models = sys.argv[1], sys.argv[2:] or DEFAULT_MODELS
    request = urllib.request.Request(URL, headers={"User-Agent": "agent-stats-prices/1"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            catalog = {item["id"]: item for item in json.load(response)["data"]}
    except Exception as error:  # keep the previous file on any fetch or parse failure
        print(f"fetch failed: {error}", file=sys.stderr)
        return 1
    text, missing = render(models, catalog)
    if missing:
        print("unpriced: " + ", ".join(missing), file=sys.stderr)
    try:
        with open(output, encoding="utf-8") as current:
            old = current.read()
    except FileNotFoundError:
        old = None
    strip = lambda body: "\n".join(line for line in (body or "").splitlines() if not line.startswith("# Generated"))
    if old is not None and strip(old) == strip(text):
        return 0
    directory = os.path.dirname(os.path.abspath(output))
    handle, temp = tempfile.mkstemp(dir=directory, prefix=".prices-")
    with os.fdopen(handle, "w", encoding="utf-8") as file:
        file.write(text)
    os.chmod(temp, 0o644)
    os.replace(temp, output)
    return 0


if __name__ == "__main__":
    sys.exit(main())

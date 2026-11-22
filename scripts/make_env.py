#!/usr/bin/env python3
"""Create a .env file with fresh random passwords (run once on a new machine).

    python3 scripts/make_env.py
"""
import base64
import os
import secrets
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
target = root / ".env"
if target.exists() and "--force" not in sys.argv:
    sys.exit(".env already exists (use --force to overwrite)")

text = (root / ".env.example").read_text()
lines = []
for line in text.splitlines():
    key, sep, value = line.partition("=")
    if sep and value.strip() == "change-me":
        value = secrets.token_hex(12)
    elif key == "AIRFLOW_FERNET_KEY":
        value = base64.urlsafe_b64encode(os.urandom(32)).decode()
    lines.append(f"{key}{sep}{value}" if sep else line)
target.write_text("\n".join(lines) + "\n")
target.chmod(0o600)
print(f"wrote {target}")

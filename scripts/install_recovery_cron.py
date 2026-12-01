#!/usr/bin/env python3
"""Install one managed hourly cron entry, preserving unrelated user entries."""

import argparse
import os
from pathlib import Path
import re
import shlex
import subprocess

ROOT = Path(__file__).resolve().parents[1]
BEGIN = "# BEGIN process_mining_topic_4 hourly recovery"
END = "# END process_mining_topic_4 hourly recovery"


def render(existing, root=ROOT):
    pattern = re.compile(r"^"+re.escape(BEGIN)+r"\n.*?^"+re.escape(END)+r"\n?", re.MULTILINE | re.DOTALL)
    existing = pattern.sub("", existing).rstrip()
    python = shlex.quote(str(root/".venv/bin/python"))
    watchdog = shlex.quote(str(root/"scripts/recovery_watchdog.py"))
    log = shlex.quote(str(root/"slurm_logs/recovery-watchdog.log"))
    entry = f"0 * * * * /usr/bin/env PATH=/usr/local/bin:/usr/bin:/bin {python} {watchdog} >> {log} 2>&1"
    return (existing+"\n\n" if existing else "")+BEGIN+"\n"+entry+"\n"+END+"\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    environment = dict(os.environ, LC_ALL="C")
    previous = subprocess.run(["crontab", "-l"], capture_output=True, text=True, env=environment)
    if previous.returncode != 0 and not (previous.returncode == 1 and "no crontab" in previous.stderr.lower()):
        raise RuntimeError(previous.stderr)
    content = render(previous.stdout)
    if not args.dry_run:
        (ROOT/"slurm_logs").mkdir(exist_ok=True)
        subprocess.run(["crontab", "-"], input=content, text=True, check=True, env=environment)
    print(content, end="")


if __name__ == "__main__":
    main()

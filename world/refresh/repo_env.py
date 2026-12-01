"""Run a command with the Mirror-Market repo's API keys in its environment, without printing them.

    repo_env.py <owner-repo> <command> [args...]

The refresh runs every exporter from its own clean clone of the repo (.cache/repo), which has no
key file. Importing the owner checkout's config.py loads that checkout's key file into os.environ
(python-dotenv, override=False), and the command is exec'd with that environment. The clone's own
config.py then finds the keys already set. No key name or value is ever written to stdout or a log.
"""
from __future__ import annotations

import os
import sys

if len(sys.argv) < 3:
    sys.exit("usage: repo_env.py <owner-repo> <command> [args...]")
owner = os.path.abspath(sys.argv[1])
if not os.path.isfile(os.path.join(owner, "config.py")):
    sys.exit(f"repo_env: no config.py in {owner}")
sys.path.insert(0, owner)
import config  # noqa: E402,F401  (side effect: loads the owner's key file into os.environ)

if not getattr(config, "ENV_FILE_LOADED", False):
    sys.exit("repo_env: the owner repo's key file did not load; keyed layers would degrade. Refusing.")
os.execvp(sys.argv[2], sys.argv[2:])

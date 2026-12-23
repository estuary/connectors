"""Fallback for the variable substitution used by tests/template.flow.yaml."""

import os
import re
import sys


if __name__ == "__main__":
    sys.stdout.write(
        re.sub(
            r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)",
            lambda match: os.environ.get(match[1] or match[2], ""),
            sys.stdin.read(),
        )
    )

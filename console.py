"""ANSI color helpers shared by the sender and receiver.

Colors are on when stdout is a terminal, forced on with FORCE_COLOR=1, and
disabled with NO_COLOR=1.
"""

import os
import sys

RESET = "\033[0m"
BOLD = "\033[1m"
RED = "\033[31m"
GREEN = "\033[32m"
YELLOW = "\033[33m"
MAGENTA = "\033[35m"
CYAN = "\033[36m"
GRAY = "\033[90m"


def _colors_enabled() -> bool:
    if os.getenv("NO_COLOR"):
        return False
    if os.getenv("FORCE_COLOR"):
        return True
    return sys.stdout.isatty()


ENABLED = _colors_enabled()
if ENABLED and os.name == "nt":
    os.system("")  # turns on ANSI escape processing in the classic Windows console


def paint(text: str, *styles: str) -> str:
    if not ENABLED or not styles:
        return text
    return "".join(styles) + text + RESET


def demarcation(text: str) -> str:
    return paint(text, BOLD, CYAN)


def header(text: str) -> str:
    return paint(text, BOLD, YELLOW)


def message(text: str) -> str:
    return paint(text, GREEN)


def debug(text: str) -> str:
    return paint(f"[DEBUG] {text}", GRAY)


def info(text: str) -> str:
    return paint(text, BOLD, MAGENTA)


def error(text: str) -> str:
    return paint(f"[ERROR] {text}", BOLD, RED)

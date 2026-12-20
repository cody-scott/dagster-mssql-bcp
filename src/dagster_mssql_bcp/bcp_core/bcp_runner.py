"""Run ``bcp`` from an argv list, with no shell.

Every value (table name, password, paths, ``bcp_arguments``) reaches ``bcp``
as one literal argument, so nothing in it is interpreted by a shell.
"""

from __future__ import annotations

import shlex
from logging import Logger
from pathlib import Path
from subprocess import PIPE, STDOUT, Popen

REDACTED = "*****"


def run_bcp(
    argv: list[str], log: Logger, cwd: str | Path | None = None
) -> tuple[str, int]:
    """Run ``argv`` and return its combined stdout and stderr, and exit code.

    ``cwd`` is the directory bcp runs in. On Linux, ``bcp ... format nul``
    writes an empty file named ``nul`` there, so pass a temporary directory.
    Each output line is sent to ``log.debug`` as it is written. If the caller
    is interrupted (for example the run is cancelled), the process is
    terminated rather than left running.
    """
    process = Popen(
        argv,
        shell=False,
        cwd=cwd,
        stdout=PIPE,
        stderr=STDOUT,
        text=True,
        encoding="utf-8",
        # bcp writes messages in the system code page on Windows; an
        # undecodable byte must not hide the message
        errors="replace",
    )
    try:
        assert process.stdout is not None, "stdout=PIPE always sets stdout"
        lines = []
        for line in process.stdout:
            log.debug(line.rstrip())
            lines.append(line)
        process.wait()
        return "".join(lines), process.returncode
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait()
        if process.stdout is not None:
            process.stdout.close()


def redact_argv(argv: list[str]) -> str:
    """Return ``argv`` as one readable command line with the password hidden.

    The value after ``-P`` (and a password attached to the flag, as in
    ``-Psecret``) becomes ``*****``. For display only: never run the result.
    """
    redacted = []
    hide_next = False
    for arg in argv:
        if hide_next:
            redacted.append(REDACTED)
            hide_next = False
        elif arg == "-P":
            redacted.append(arg)
            hide_next = True
        elif arg.startswith("-P"):
            redacted.append(f"-P{REDACTED}")
        else:
            redacted.append(arg)
    return shlex.join(redacted)

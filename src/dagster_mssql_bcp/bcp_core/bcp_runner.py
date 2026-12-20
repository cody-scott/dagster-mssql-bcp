"""Run ``bcp`` from an argv list, with no shell.

Every value (table name, password, paths, ``bcp_arguments``) reaches ``bcp``
as one literal argument, so nothing in it is interpreted by a shell.
"""

from __future__ import annotations

import shlex
from collections.abc import Iterable, Iterator
from logging import Logger
from pathlib import Path
from subprocess import PIPE, STDOUT, Popen, TimeoutExpired

REDACTED = "*****"

# how long bcp gets to exit after it is asked to stop, before it is killed
TERMINATE_TIMEOUT_SECONDS = 10


def run_bcp(
    argv: list[str],
    log: Logger,
    cwd: str | Path | None = None,
    secrets: Iterable[str] = (),
) -> tuple[str, int]:
    """Run ``argv`` and return its combined stdout and stderr, and exit code.

    ``cwd`` is the directory bcp runs in. On Linux, ``bcp ... format nul``
    writes an empty file named ``nul`` there, so pass a temporary directory.
    Each output line is sent to ``log.debug`` as it is written, with every
    value in ``secrets`` replaced by ``*****``; the returned output is
    redacted the same way. If the caller is interrupted (for example the run
    is cancelled), the process is stopped rather than left running.
    """
    secrets = _usable_secrets(secrets)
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
        stdout = process.stdout
        if stdout is None:  # stdout=PIPE always sets it
            raise RuntimeError("bcp was started without an output pipe")
        lines = []
        for line in stdout:
            line = redact_text(line, secrets)
            log.debug(line.rstrip())
            lines.append(line)
        process.wait()
        return "".join(lines), process.returncode
    finally:
        if process.poll() is None:
            _stop(process)
        if process.stdout is not None:
            process.stdout.close()


def _stop(process: Popen) -> None:
    """Terminate ``process`` and reap it; kill it if it does not exit in time.

    A second interrupt while waiting also kills it, then propagates.
    """
    process.terminate()
    try:
        process.wait(timeout=TERMINATE_TIMEOUT_SECONDS)
    except TimeoutExpired:
        process.kill()
        process.wait()
    except BaseException:
        process.kill()
        process.wait()
        raise


def _usable_secrets(secrets: Iterable[str]) -> list[str]:
    # an empty secret would match everywhere; longest first, so a secret that
    # contains another is replaced whole
    return sorted({s for s in secrets if s}, key=len, reverse=True)


def redact_text(text: str, secrets: Iterable[str]) -> str:
    """Return ``text`` with every occurrence of each secret replaced."""
    for secret in _usable_secrets(secrets):
        text = text.replace(secret, REDACTED)
    return text


def _password_slots(argv: list[str]) -> Iterator[tuple[int, str, str]]:
    """Yield ``(index, prefix, password)`` for each password in ``argv``.

    bcp takes the password as the item after ``-P``, or attached to the flag
    (``-Psecret``). ``prefix`` is what precedes the password within
    ``argv[index]``: empty for the first form, ``-P`` for the second.
    """
    hide_next = False
    for index, arg in enumerate(argv):
        if hide_next:
            yield index, "", arg
            hide_next = False
        elif arg == "-P":
            hide_next = True
        elif arg.startswith("-P"):
            yield index, "-P", arg[2:]


def argv_passwords(argv: list[str]) -> list[str]:
    """The passwords ``argv`` passes to bcp through ``-P``, in order."""
    return [password for _, _, password in _password_slots(argv)]


def redact_argv(argv: list[str], secrets: Iterable[str] = ()) -> str:
    """Return ``argv`` as one readable command line with the password hidden.

    The value after ``-P`` (and a password attached to the flag, as in
    ``-Psecret``) becomes ``*****``. Every occurrence of a value in
    ``secrets`` is replaced too, so the password stays hidden even when
    another item (a username of ``-P``, say) is mistaken for the flag. For
    display only: never run the result.
    """
    redacted = [redact_text(arg, secrets) for arg in argv]
    for index, prefix, _ in _password_slots(redacted):
        redacted[index] = f"{prefix}{REDACTED}"
    return shlex.join(redacted)

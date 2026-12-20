"""Run ``bcp`` from an argv list, with no shell, and read what it reports.

Every value (table name, password, paths, ``bcp_arguments``) reaches ``bcp``
as one literal argument, so nothing in it is interpreted by a shell. This
module holds everything that depends on bcp's command line and output
formats; ``BCPCore`` decides what to load and calls it.
"""

from __future__ import annotations

import os
import re
import shlex
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from logging import Logger
from pathlib import Path
from subprocess import PIPE, STDOUT, Popen, TimeoutExpired, list2cmdline

REDACTED = "*****"

# how long bcp gets to exit after it is asked to stop, before it is killed
TERMINATE_TIMEOUT_SECONDS = 10

# the login and connection flags always take a value: an empty one is passed
# as an empty argument, since a bare -P would make bcp read the next flag as
# the password
FLAGS_WITH_VALUE = frozenset({"-U", "-P", "-d", "-S"})

# bcp can exit 0 and still report a failure: this marks the lines that do
ERROR_MARKER = "Error"

# the command line is shown the way the platform's own shell would quote it
_WINDOWS = os.name == "nt"


@dataclass(frozen=True)
class BcpCommand:
    """A bcp argv and the passwords it carries, which are never shown."""

    argv: tuple[str, ...]
    secrets: tuple[str, ...]

    def redacted(self) -> str:
        """The command line for logs and errors, every password hidden."""
        return redact_argv(self.argv, self.secrets)


def arg_value(value: object) -> str:
    """A ``bcp_arguments`` value as the literal argv item: ``None`` is empty,
    anything else its ``str``."""
    return "" if value is None else str(value)


def option_argv(options: Mapping[str, object]) -> list[str]:
    """``options`` as argv items, in order, each value literal.

    A flag with an empty value (such as ``-u`` or ``-c``) becomes a bare
    flag, except those in ``FLAGS_WITH_VALUE``.
    """
    argv: list[str] = []
    for flag, value in options.items():
        argv.append(flag)
        value = arg_value(value)
        if value != "" or flag in FLAGS_WITH_VALUE:
            argv.append(value)
    return argv


def run_bcp(
    argv: Iterable[str],
    log: Logger,
    *,
    cwd: str | Path,
    secrets: Iterable[str],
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
        list(argv),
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


def output_errors(output: str) -> str:
    """The lines of bcp's output that report an error."""
    return "\n".join(
        line.strip() for line in output.splitlines() if ERROR_MARKER in line
    )


def error_file_detail(csv_file_path: Path, error_file_path: Path) -> str:
    """The first line of bcp's error file, with the failing column's name.

    Empty when bcp wrote no error file, as when it fails before the load
    starts (a login failure, for example).
    """
    # read as UTF-8 with errors="replace", not the platform default
    # (cp1252 on Windows), so decoding never hides the bcp error
    try:
        error_lines = error_file_path.read_text(
            encoding="utf-8", errors="replace"
        ).splitlines()
    except OSError:
        error_lines = []
    error_line = next((line.strip() for line in error_lines if line.strip()), "")
    if not error_line:
        return ""

    column_number = re.search(r"(?<=Column )\d+", error_line)
    if column_number is None:
        return error_line
    column_index = int(column_number.group(0)) - 1
    # the header names the columns; if it can't be read, the error line
    # alone must still be reported
    try:
        with csv_file_path.open(encoding="utf-8", errors="replace") as csv_file:
            header = csv_file.readline().rstrip("\r\n").split("\t")
    except OSError:
        return error_line
    if 0 <= column_index < len(header):
        return f"{error_line} - column name: {header[column_index]}"
    return error_line


def _usable_secrets(secrets: Iterable[str]) -> list[str]:
    # an empty secret would match everywhere; longest first, so a secret that
    # contains another is replaced whole
    return sorted({s for s in secrets if s}, key=len, reverse=True)


def redact_text(text: str, secrets: Iterable[str]) -> str:
    """Return ``text`` with every occurrence of each secret replaced."""
    for secret in _usable_secrets(secrets):
        text = text.replace(secret, REDACTED)
    return text


def _password_slots(argv: Iterable[str]) -> Iterator[tuple[int, str, str]]:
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


def argv_passwords(argv: Iterable[str]) -> list[str]:
    """The passwords ``argv`` passes to bcp through ``-P``, in order."""
    return [password for _, _, password in _password_slots(argv)]


def redact_argv(argv: Iterable[str], secrets: Iterable[str]) -> str:
    """Return ``argv`` as one readable command line with the password hidden.

    The value after ``-P`` (and a password attached to the flag, as in
    ``-Psecret``) becomes ``*****``. Every occurrence of a value in
    ``secrets`` is replaced too, so the password stays hidden even when
    another item (a username of ``-P``, say) is mistaken for the flag. Items
    are quoted the way the platform's shell would quote them. For display
    only: never run the result.
    """
    redacted = [redact_text(arg, secrets) for arg in argv]
    for index, prefix, _ in _password_slots(redacted):
        redacted[index] = f"{prefix}{REDACTED}"
    return list2cmdline(redacted) if _WINDOWS else shlex.join(redacted)

"""Unit tests for running bcp without a shell. No database needed: bcp is
replaced by a small Python script or a fake ``_run_bcp``."""

import logging
import sys
import textwrap
from pathlib import Path

import pytest

from dagster_mssql_bcp.bcp_core import BCPConnectionConfig
from dagster_mssql_bcp.bcp_core.bcp_runner import (
    argv_passwords,
    redact_argv,
    redact_text,
    run_bcp,
)
from dagster_mssql_bcp.bcp_polars import PolarsBCP

HOSTILE_PASSWORD = "p$w d\"x;y$(touch x)"


def make_offline_engine(**overrides) -> PolarsBCP:
    """An engine on fixed fake settings, for tests that never reach a
    database."""
    settings = {
        "host": "localhost",
        "port": "1433",
        "database": "db",
        "staging_database": "stage",
        "username": "u",
        "password": "pw",
    }
    settings.update(overrides)
    return PolarsBCP(config=BCPConnectionConfig(**settings))


class TestParseBcpArgs:
    def test_order(self):
        argv = make_offline_engine()._parse_bcp_args({"-c": "", "-f": "x.fmt"})
        assert argv == [
            "-U", "u",
            "-P", "pw",
            "-d", "stage",
            "-S", "localhost,1433",
            "-c",
            "-f", "x.fmt",
        ]

    def test_no_login_without_username_and_password(self):
        argv = make_offline_engine(username=None, password=None)._parse_bcp_args({})
        assert argv == ["-d", "stage", "-S", "localhost,1433"]

    def test_bcp_arguments_last(self):
        engine = make_offline_engine(bcp_arguments={"-u": "", "-b": 20})
        argv = engine._parse_bcp_args({"-c": ""})
        assert argv[-4:] == ["-c", "-u", "-b", "20"]

    def test_bcp_arguments_override_in_place(self):
        engine = make_offline_engine(bcp_arguments={"-b": "20", "-d": "other", "-P": "x"})
        argv = engine._parse_bcp_args({"-b": "5000", "-c": ""})
        assert argv == [
            "-U", "u",
            "-P", "x",
            "-d", "other",
            "-S", "localhost,1433",
            "-b", "20",
            "-c",
        ]

    def test_empty_login_values_are_kept(self):
        # a bare -P would make bcp read -d as the password
        argv = make_offline_engine(username="", password="")._parse_bcp_args({})
        assert argv == ["-U", "", "-P", "", "-d", "stage", "-S", "localhost,1433"]

    def test_empty_login_value_from_bcp_arguments_is_kept(self):
        argv = make_offline_engine(bcp_arguments={"-P": ""})._parse_bcp_args({"-c": ""})
        assert argv[argv.index("-P") + 1] == ""

    def test_values_are_literal(self):
        engine = make_offline_engine(
            password=HOSTILE_PASSWORD, staging_database="stage; touch /tmp/pwned"
        )
        argv = engine._parse_bcp_args({"-t": "\t", "-r": "\n", "-f": "a b/c.fmt"})
        assert argv[argv.index("-P") + 1] == HOSTILE_PASSWORD
        assert argv[argv.index("-d") + 1] == "stage; touch /tmp/pwned"
        assert argv[argv.index("-t") + 1] == "\t"
        assert argv[argv.index("-r") + 1] == "\n"
        assert argv[argv.index("-f") + 1] == "a b/c.fmt"


class TestRedactArgv:
    def test_password_hidden(self):
        line = redact_argv(["bcp", "-U", "u", "-P", HOSTILE_PASSWORD, "-d", "db"])
        assert HOSTILE_PASSWORD not in line
        assert "touch" not in line
        assert line == "bcp -U u -P '*****' -d db"

    def test_attached_password_hidden(self):
        assert redact_argv(["bcp", "-Psecret"]) == "bcp '-P*****'"

    def test_password_hidden_when_another_item_is_dash_p(self):
        # a username of -P must not take the slot of the real password
        line = redact_argv(
            ["bcp", "-U", "-P", "-P", HOSTILE_PASSWORD, "-d", "db"],
            secrets=[HOSTILE_PASSWORD],
        )
        assert HOSTILE_PASSWORD not in line
        assert "touch" not in line

    def test_secret_hidden_anywhere(self):
        line = redact_argv(["bcp", f"x{HOSTILE_PASSWORD}y"], secrets=[HOSTILE_PASSWORD])
        assert HOSTILE_PASSWORD not in line
        assert line == "bcp 'x*****y'"

    def test_empty_password_shown_as_redacted(self):
        assert redact_argv(["bcp", "-P", "", "-d", "db"], secrets=[""]) == (
            "bcp -P '*****' -d db"
        )

    def test_without_password(self):
        assert redact_argv(["bcp", "[s].[t]", "in", "a b.csv", "-T"]) == (
            "bcp '[s].[t]' in 'a b.csv' -T"
        )


class TestArgvPasswords:
    def test_after_flag_and_attached(self):
        assert argv_passwords(["bcp", "-P", "a", "-d", "db", "-Pb"]) == ["a", "b"]

    def test_item_after_dash_p_is_never_a_flag(self):
        # the item after -P is its value, even when it is "-P" itself
        assert argv_passwords(["-P", "-P", "x"]) == ["-P"]

    def test_trailing_flag_and_none(self):
        assert argv_passwords(["bcp", "-T", "-P"]) == []


class TestRedactText:
    def test_every_occurrence(self):
        assert redact_text("a pw b pw", ["pw"]) == "a ***** b *****"

    def test_empty_secret_ignored(self):
        assert redact_text("abc", [""]) == "abc"

    def test_longest_secret_first(self):
        assert redact_text("secret123", ["secret", "secret123"]) == "*****"


class ListLog:
    def __init__(self):
        self.lines: list[str] = []

    def debug(self, msg):
        self.lines.append(msg)


@pytest.fixture
def fake_bcp(tmp_path) -> Path:
    """A fake bcp that prints each argument and exits with the code in its
    first argument."""
    script = tmp_path / "fake_bcp.py"
    script.write_text(
        textwrap.dedent(
            """
            import sys
            for arg in sys.argv[2:]:
                print(f"arg:{arg!r}", flush=True)
            sys.exit(int(sys.argv[1]))
            """
        ),
        encoding="utf-8",
    )
    return script


class TestRunBcp:
    def test_output_and_exit_code(self, fake_bcp):
        log = ListLog()
        output, code = run_bcp([sys.executable, str(fake_bcp), "3", "a", "b"], log)
        assert code == 3
        assert output.splitlines() == ["arg:'a'", "arg:'b'"]
        assert log.lines == ["arg:'a'", "arg:'b'"]

    def test_output_redacted(self, fake_bcp):
        log = ListLog()
        output, _ = run_bcp(
            [sys.executable, str(fake_bcp), "0", HOSTILE_PASSWORD],
            log,
            secrets=[HOSTILE_PASSWORD],
        )
        assert HOSTILE_PASSWORD not in output
        assert not any(HOSTILE_PASSWORD in line for line in log.lines)
        assert output.splitlines() == ["arg:'*****'"]

    def test_cwd(self, tmp_path):
        script = tmp_path / "cwd.py"
        script.write_text("import os\nprint(os.getcwd())\n", encoding="utf-8")
        run_dir = tmp_path / "run"
        run_dir.mkdir()
        output, _ = run_bcp([sys.executable, str(script)], ListLog(), cwd=run_dir)
        assert Path(output.strip()).resolve() == run_dir.resolve()

    def test_no_shell(self, fake_bcp, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        hostile = "$(touch pwned) `touch pwned2`; touch pwned3 | x & y > z"
        output, code = run_bcp(
            [sys.executable, str(fake_bcp), "0", hostile, HOSTILE_PASSWORD],
            ListLog(),
        )
        assert code == 0
        assert output.splitlines() == [f"arg:{hostile!r}", f"arg:{HOSTILE_PASSWORD!r}"]
        assert not any(tmp_path.glob("pwned*"))
        assert not (tmp_path / "z").exists()

    def test_terminated_when_interrupted(self, tmp_path, monkeypatch):
        from dagster_mssql_bcp.bcp_core import bcp_runner

        script = tmp_path / "slow.py"
        script.write_text(
            'import time\nprint("started", flush=True)\ntime.sleep(60)\n',
            encoding="utf-8",
        )
        processes = []

        class RecordingPopen(bcp_runner.Popen):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                processes.append(self)

        monkeypatch.setattr(bcp_runner, "Popen", RecordingPopen)

        class InterruptingLog:
            def debug(self, msg):
                raise KeyboardInterrupt

        with pytest.raises(KeyboardInterrupt):
            run_bcp([sys.executable, str(script)], InterruptingLog())
        [process] = processes
        # exited (terminated and reaped) rather than left sleeping
        assert process.returncode is not None


class TestStop:
    """A process that ignores terminate() is killed, not waited on forever."""

    class StubbornProcess:
        def __init__(self, wait_error):
            self.calls: list[str] = []
            self.wait_error = wait_error

        def terminate(self):
            self.calls.append("terminate")

        def kill(self):
            self.calls.append("kill")

        def wait(self, timeout=None):
            self.calls.append(f"wait({timeout})")
            if timeout is not None:
                raise self.wait_error

    def test_killed_after_timeout(self):
        from subprocess import TimeoutExpired

        from dagster_mssql_bcp.bcp_core import bcp_runner

        process = self.StubbornProcess(TimeoutExpired("bcp", 1))
        bcp_runner._stop(process)
        timeout = bcp_runner.TERMINATE_TIMEOUT_SECONDS
        assert process.calls == ["terminate", f"wait({timeout})", "kill", "wait(None)"]

    def test_killed_on_second_interrupt(self):
        from dagster_mssql_bcp.bcp_core import bcp_runner

        process = self.StubbornProcess(KeyboardInterrupt())
        with pytest.raises(KeyboardInterrupt):
            bcp_runner._stop(process)
        assert process.calls[-2:] == ["kill", "wait(None)"]


class TestBcpSecrets:
    def test_configured_password(self):
        assert make_offline_engine(password="pw")._bcp_secrets() == ["pw"]

    def test_no_password(self):
        assert make_offline_engine(password=None)._bcp_secrets() == []

    def test_bcp_arguments_passwords(self):
        engine = make_offline_engine(bcp_arguments={"-P": "other", "-Pattached": ""})
        assert engine._bcp_secrets() == ["pw", "other", "attached"]


class TestBcpCommands:
    """The argv that format file generation and the load pass to bcp."""

    @pytest.fixture
    def engine(self, monkeypatch):
        engine = make_offline_engine(password=HOSTILE_PASSWORD, bcp_path="/x/bcp")
        self.calls: list[list[str]] = []

        def fake_run(argv, cwd):
            self.calls.append(argv)
            self.cwds.append(cwd)
            return "", 0

        self.cwds: list = []

        monkeypatch.setattr(engine, "_run_bcp", fake_run)
        monkeypatch.setattr(engine, "_replace_format_file_column_names", lambda _: None)
        return engine

    def test_format_file(self, engine, tmp_path):
        engine._generate_format_file("a]b", "t$(touch x)", tmp_path / "f.fmt")
        [argv] = self.calls
        assert self.cwds == [tmp_path]
        assert argv[:4] == ["/x/bcp", "[a]]b].[t$(touch x)]", "format", "nul"]
        assert argv[argv.index("-f") + 1] == str(tmp_path / "f.fmt")
        assert argv[argv.index("-P") + 1] == HOSTILE_PASSWORD

    def test_insert(self, engine, tmp_path):
        engine._insert_with_bcp(
            "s", "t", tmp_path / "d.csv", tmp_path / "f.fmt", tmp_path / "e.err"
        )
        [argv] = self.calls
        assert self.cwds == [tmp_path]
        assert argv[:4] == ["/x/bcp", "[s].[t]", "in", str(tmp_path / "d.csv")]
        assert argv[argv.index("-e") + 1] == str(tmp_path / "e.err")
        assert argv[argv.index("-t") + 1] == "\t"
        assert argv[argv.index("-m") + 1] == "1"
        assert argv[argv.index("-F") + 1] == "2"


class TestBcpFailures:
    @pytest.fixture
    def engine(self):
        return make_offline_engine(password=HOSTILE_PASSWORD)

    def fail_with(self, engine, monkeypatch, output, code):
        monkeypatch.setattr(engine, "_run_bcp", lambda argv, cwd: (output, code))

    def test_format_file_failure(self, engine, monkeypatch, tmp_path):
        self.fail_with(engine, monkeypatch, "SQLState = 28000, Error = login failed\n", 1)
        with pytest.raises(RuntimeError) as error:
            engine._generate_format_file("s", "t", tmp_path / "f.fmt")
        message = str(error.value)
        assert "exit code 1" in message
        assert "login failed" in message
        assert "-P '*****'" in message
        assert HOSTILE_PASSWORD not in message

    def test_missing_error_file_keeps_bcp_error(self, engine, monkeypatch, tmp_path):
        self.fail_with(
            engine, monkeypatch, "Starting copy...\nSQLState = 28000, Error = login failed\n", 1
        )
        csv_file = tmp_path / "d.csv"
        csv_file.write_text("a\n1\n", encoding="utf-8")
        with pytest.raises(RuntimeError) as error:
            engine._insert_with_bcp(
                "s", "t", csv_file, tmp_path / "f.fmt", tmp_path / "missing.err"
            )
        message = str(error.value)
        assert "exit code 1" in message
        assert "SQLState = 28000, Error = login failed" in message
        assert "Starting copy" not in message
        assert HOSTILE_PASSWORD not in message

    def test_error_file_first_line_and_column(self, engine, monkeypatch, tmp_path):
        self.fail_with(engine, monkeypatch, "Error = conversion\n", 0)
        csv_file = tmp_path / "d.csv"
        csv_file.write_text("a\tb\n1\tx\n", encoding="utf-8")
        error_file = tmp_path / "e.err"
        error_file.write_text(
            "#@ Row 2, Column 2: Invalid character value\nx\n", encoding="utf-8"
        )
        with pytest.raises(RuntimeError) as error:
            engine._insert_with_bcp("s", "t", csv_file, tmp_path / "f.fmt", error_file)
        message = str(error.value)
        assert "exit code 0" in message
        assert "#@ Row 2, Column 2: Invalid character value - column name: b" in message
        assert "\nx" not in message

    def test_missing_csv_keeps_error_line(self, engine, monkeypatch, tmp_path):
        self.fail_with(engine, monkeypatch, "", 1)
        error_file = tmp_path / "e.err"
        error_file.write_text("#@ Row 2, Column 1: bad\n", encoding="utf-8")
        with pytest.raises(RuntimeError, match="Column 1: bad$"):
            engine._insert_with_bcp(
                "s", "t", tmp_path / "missing.csv", tmp_path / "f.fmt", error_file
            )

    def test_empty_csv_keeps_error_line(self, engine, monkeypatch, tmp_path):
        self.fail_with(engine, monkeypatch, "", 1)
        csv_file = tmp_path / "d.csv"
        csv_file.write_text("", encoding="utf-8")
        error_file = tmp_path / "e.err"
        error_file.write_text("#@ Row 2, Column 2: bad\n", encoding="utf-8")
        with pytest.raises(RuntimeError, match="Column 2: bad$"):
            engine._insert_with_bcp("s", "t", csv_file, tmp_path / "f.fmt", error_file)

    def test_password_in_bcp_output_redacted(self, engine, monkeypatch, tmp_path):
        self.fail_with(
            engine, monkeypatch, f"Error = login failed for {HOSTILE_PASSWORD}\n", 1
        )
        with pytest.raises(RuntimeError) as error:
            engine._generate_format_file("s", "t", tmp_path / "f.fmt")
        assert HOSTILE_PASSWORD not in str(error.value)
        assert "login failed for *****" in str(error.value)

    def test_password_hidden_when_username_is_dash_p(self, monkeypatch, tmp_path):
        engine = make_offline_engine(username="-P", password=HOSTILE_PASSWORD)
        self.fail_with(engine, monkeypatch, "Error = x\n", 1)
        with pytest.raises(RuntimeError) as error:
            engine._generate_format_file("s", "t", tmp_path / "f.fmt")
        assert HOSTILE_PASSWORD not in str(error.value)

    def test_short_password_keeps_exit_code(self, monkeypatch, tmp_path):
        engine = make_offline_engine(password="1")
        self.fail_with(engine, monkeypatch, "Error = login failed for 1\n", 1)
        with pytest.raises(RuntimeError) as error:
            engine._generate_format_file("s", "t", tmp_path / "f.fmt")
        message = str(error.value)
        assert message.startswith("bcp format file generation failed with exit code 1: ")
        assert "-P '*****'" in message
        assert "login failed for *****" in message

    def test_column_number_out_of_range(self, engine, monkeypatch, tmp_path):
        self.fail_with(engine, monkeypatch, "", 1)
        csv_file = tmp_path / "d.csv"
        csv_file.write_text("a\n1\n", encoding="utf-8")
        error_file = tmp_path / "e.err"
        error_file.write_text("#@ Row 2, Column 9: bad\n", encoding="utf-8")
        with pytest.raises(RuntimeError, match="Column 9: bad$"):
            engine._insert_with_bcp("s", "t", csv_file, tmp_path / "f.fmt", error_file)


def test_command_logged_redacted(caplog, monkeypatch):
    from dagster_mssql_bcp.bcp_core import bcp_core

    engine = make_offline_engine(password=HOSTILE_PASSWORD)
    ran = []
    monkeypatch.setattr(
        bcp_core,
        "run_bcp",
        lambda argv, log, cwd, secrets: ran.append((argv, secrets)) or ("", 0),
    )
    with caplog.at_level(logging.DEBUG):
        engine._run_bcp(["bcp", *engine._parse_bcp_args({"-r": "\n"})], Path("."))
    [(argv, secrets)] = ran
    assert HOSTILE_PASSWORD in argv
    assert secrets == [HOSTILE_PASSWORD]
    assert HOSTILE_PASSWORD not in caplog.text
    assert "-P '*****'" in caplog.text

"""Unit tests for running bcp without a shell. No database needed: bcp is
replaced by a small Python script or a fake ``_run_bcp``."""

import logging
import sys
import textwrap
from pathlib import Path

import pytest

from dagster_mssql_bcp.bcp_core import BCPConnectionConfig
from dagster_mssql_bcp.bcp_core.bcp_runner import redact_argv, run_bcp
from dagster_mssql_bcp.bcp_polars import PolarsBCP

HOSTILE_PASSWORD = "p$w d\"x;y$(touch x)"


def make_engine(**overrides) -> PolarsBCP:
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
        argv = make_engine()._parse_bcp_args({"-c": "", "-f": "x.fmt"})
        assert argv == [
            "-U", "u",
            "-P", "pw",
            "-d", "stage",
            "-S", "localhost,1433",
            "-c",
            "-f", "x.fmt",
        ]

    def test_no_login_without_username_and_password(self):
        argv = make_engine(username=None, password=None)._parse_bcp_args({})
        assert argv == ["-d", "stage", "-S", "localhost,1433"]

    def test_bcp_arguments_last(self):
        engine = make_engine(bcp_arguments={"-u": "", "-b": 20})
        argv = engine._parse_bcp_args({"-c": ""})
        assert argv[-4:] == ["-c", "-u", "-b", "20"]

    def test_bcp_arguments_override_in_place(self):
        engine = make_engine(bcp_arguments={"-b": "20", "-d": "other", "-P": "x"})
        argv = engine._parse_bcp_args({"-b": "5000", "-c": ""})
        assert argv == [
            "-U", "u",
            "-P", "x",
            "-d", "other",
            "-S", "localhost,1433",
            "-b", "20",
            "-c",
        ]

    def test_values_are_literal(self):
        engine = make_engine(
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

    def test_without_password(self):
        assert redact_argv(["bcp", "[s].[t]", "in", "a b.csv", "-T"]) == (
            "bcp '[s].[t]' in 'a b.csv' -T"
        )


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


class TestBcpCommands:
    """The argv that format file generation and the load pass to bcp."""

    @pytest.fixture
    def engine(self, monkeypatch):
        engine = make_engine(password=HOSTILE_PASSWORD, bcp_path="/x/bcp")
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
        assert "-m1" in argv


class TestBcpFailures:
    @pytest.fixture
    def engine(self):
        return make_engine(password=HOSTILE_PASSWORD)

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

    engine = make_engine(password=HOSTILE_PASSWORD)
    ran = []
    monkeypatch.setattr(
        bcp_core, "run_bcp", lambda argv, log, cwd: ran.append(argv) or ("", 0)
    )
    with caplog.at_level(logging.DEBUG):
        engine._run_bcp(["bcp", *engine._parse_bcp_args({"-r": "\n"})], Path("."))
    [argv] = ran
    assert HOSTILE_PASSWORD in argv
    assert HOSTILE_PASSWORD not in caplog.text
    assert "-P '*****'" in caplog.text

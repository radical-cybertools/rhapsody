"""rhapsody.testing as another package uses it, in pytest-asyncio's strict and auto modes.

RHAPSODY's own tests run in auto mode, so these run the suite in a separate pytest process, as an
engine's package would, and check what ``import rhapsody`` and a missing pytest do.
"""

import subprocess
import sys
import textwrap

ECHO_SUBCLASS = """
import pytest
import pytest_asyncio

from rhapsody.testing.agents import AgentBackendConformance
from rhapsody.testing.echo_agent import EchoAgentBackend
from rhapsody.testing.echo_agent import EchoEngine


class TestEcho(AgentBackendConformance):
    @{fixture}
    async def engine(self):
        backend = EchoAgentBackend()
        yield {engine}
        await backend.shutdown()

    def test_a_sync_check_an_engine_adds(self):
        assert EchoEngine(EchoAgentBackend()).answer("a0", "hi") == "a0 re: hi"
"""


def run_suite(pytester, mode, fixture="pytest_asyncio.fixture", engine="EchoEngine(backend)"):
    pytester.makepyfile(test_echo=ECHO_SUBCLASS.format(fixture=fixture, engine=engine))
    return pytester.runpytest_subprocess(
        "-p",
        "no:cacheprovider",
        "-o",
        f"asyncio_mode={mode}",
        "-o",
        "asyncio_default_fixture_loop_scope=function",
        # A sync test of the subclass must not carry the asyncio mark (pytest-asyncio warns).
        "-W",
        "error::pytest.PytestWarning",
    )


# The echo engine takes a starting history, so the check that an engine without one refuses it
# skips.
OUTCOMES = {"passed": 26, "skipped": 1}


def test_the_suite_passes_in_strict_mode(pytester):
    run_suite(pytester, "strict").assert_outcomes(**OUTCOMES)


def test_the_suite_passes_in_auto_mode_with_a_plain_fixture(pytester):
    run_suite(pytester, "auto", fixture="pytest.fixture").assert_outcomes(**OUTCOMES)


def test_a_failed_check_shows_its_values(pytester):
    class_engine = (
        "type('Loud', (EchoEngine,), {'answer': lambda self, a, p: f'{a} RE: {p}'})(backend)"
    )

    result = run_suite(pytester, "strict", engine=class_engine)

    assert result.ret == 1
    result.stdout.fnmatch_lines(["*'a0 re: hello' == 'a0 RE: hello'*"])


def python(code: str) -> subprocess.CompletedProcess:
    return subprocess.run(  # noqa: S603 - this interpreter, a fixed script
        [sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, check=False
    )


def test_importing_rhapsody_imports_neither_the_suite_nor_pytest():
    out = python("""
        import sys
        import rhapsody
        print(sorted(m for m in ("rhapsody.testing", "pytest") if m in sys.modules))
        """)

    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "[]"


def test_the_echo_engine_imports_without_pytest():
    out = python("""
        import sys
        sys.modules["pytest"] = sys.modules["pytest_asyncio"] = None
        from rhapsody.testing.echo_agent import EchoAgentBackend, EchoEngine
        """)

    assert out.returncode == 0, out.stderr


def test_the_suite_without_pytest_or_pytest_asyncio_gives_the_install_command():
    for missing in ("pytest", "pytest_asyncio"):
        out = python(f"""
            import sys
            sys.modules["{missing}"] = None
            import rhapsody.testing.agents
            """)

        assert out.returncode == 1
        assert "pip install 'rhapsody-py[testing]'" in out.stderr, (missing, out.stderr)

"""The shell commands a spoken yes may approve, recognised in full and never by elimination.

An agent's approval names a command as text. A command is routine when every word of it fits one of the forms
below: one program, flags from that program's own list, and paths inside the project. Anything a shell would
expand, chain, pipe or redirect is refused before the words are read, quoted or not. A command that fits no form is
not judged harmful; it waits for a tap.
"""

import os
import re
import shlex
from dataclasses import dataclass
from pathlib import Path

_SHELL_SYNTAX = re.compile(r"[^\x20-\x7e]|[;&|<>$`(){}\[\]*?!#\\]")


# Names of files and folders likely to hold secrets, and .git, whose hooks and config run commands. One part of a path each.
_SENSITIVE = re.compile(
    r"\.env.*|\.(?:git|ssh|aws|azure|gnupg|kube|docker|netrc|npmrc|pypirc|pgpass|htpasswd|git-credentials)|_netrc|id_(?:rsa|dsa|ecdsa|ed25519).*"
    r"|.*\.(?:pem|key|p12|pfx|jks|keystore|kdbx|ppk|gpg)|(?:.*[._-])?(?:secret|credential|password|passwd|token|api[._-]?key)s?(?:[._-].*)?",
    re.I,
)


@dataclass(frozen=True)
class _Form:
    words: tuple[str, ...]  # the program and its subcommand
    spoken: str  # what a call says it does
    flags: str = r"(?!)"  # a pattern each flag must match in full; none by default
    paths: bool = False  # whether names, patterns and paths inside the project may follow


_GIT_VIEW = r"--stat|--name-only|--name-status|--oneline|--graph|--all|--decorate|--cached|--staged|--|-p|-w|-n|-n?\d+|-U\d+"
_SCRIPTS = (("test", "Run the tests."), ("lint", "Run the linter."), ("typecheck", "Check the types."), ("check", "Run the project's checks."), ("build", "Build the project."))
_FORMS = (
    _Form(("pytest",), "Run the tests.", r"-[qvxsl]+|-r[a-zA-Z]+|-k|-m|--lf|--ff|--last-failed|--failed-first|--no-header|--tb=\w+|--(?:maxfail|durations)=\d+", True),
    _Form(("cargo", "test"), "Run the tests.", r"-[qv]+|--workspace|--all-targets|--all-features|--release", True),
    _Form(("cargo", "check"), "Check that the project compiles.", r"-[qv]+|--workspace|--all-targets|--all-features"),
    _Form(("cargo", "clippy"), "Run the linter.", r"-[qv]+|--workspace|--all-targets|--all-features"),
    _Form(("go", "test"), "Run the tests.", r"-v|-race|-short|-run|-count=\d+", True),
    _Form(("go", "vet"), "Run the linter.", paths=True),
    _Form(("ruff", "check"), "Run the linter.", r"-q|--quiet|--statistics", True),
    _Form(("mypy",), "Check the types.", paths=True),
    *(_Form((tool, *run, script), spoken) for tool in ("npm", "pnpm", "yarn") for script, spoken in _SCRIPTS for run in ((("run",), ()) if script == "test" else (("run",),))),
    *(_Form(("make", script), spoken) for script, spoken in _SCRIPTS if script in ("test", "lint", "check")),
    _Form(("git", "status"), "Look at the git status.", r"-[sb]+|--short|--branch|--porcelain"),
    _Form(("git", "diff"), "Look at the git changes.", _GIT_VIEW, True),
    _Form(("git", "log"), "Look at the git history.", _GIT_VIEW, True),
    _Form(("git", "show"), "Look at a git commit.", _GIT_VIEW, True),
    _Form(("git", "branch"), "List the git branches.", r"-[arv]+|--show-current|--list"),
    _Form(("ls",), "List some files.", r"-[aAlhtrSR1F]+", True),
    _Form(("cat",), "Read a file.", r"-[nb]+", True),
    _Form(("head",), "Read a file.", r"-n|-n?\d+", True),
    _Form(("tail",), "Read a file.", r"-n|-n?\d+", True),
    _Form(("wc",), "Count the lines in a file.", r"-[lwc]+", True),
    # Not -r: it would read .env and follow links out of the project. rg skips hidden and ignored files.
    _Form(("grep",), "Search the files.", r"-[nilwcvEFHhos]+|-[ABCm]\d+", True),
    _Form(("rg",), "Search the files.", r"-[nilwcvFSsHho]+|-[ABCm]\d+|-t|--files", True),
    _Form(("pwd",), "Show the current folder."),
)
_PYTHON_MODULES = frozenset({"pytest", "ruff", "mypy"})


def sensitive(text: str) -> bool:
    """Whether any path in the text, or a revision's path such as HEAD:.env, names a file a yes must not open or change."""
    return any(_SENSITIVE.fullmatch(part) for part in re.split(r"[/:\s]+", text))


def ordinary_path(word: str, cwd: str) -> bool:
    """Whether a word, read as a path, stays in the project and names no sensitive file, links followed.

    A pattern or a revision reads as a harmless relative path.
    """
    if word.startswith(("-", "~")) or ".." in word.split("/"):
        return False
    root = Path(cwd).resolve()
    real = Path(cwd, word).resolve()
    return real.is_relative_to(root) and not sensitive(os.path.relpath(Path(cwd, word), cwd)) and not sensitive(str(real.relative_to(root)))


def routine(command: str, cwd: str) -> str | None:
    """What a routine command does, in words fit to be spoken, or None for one that waits for a tap."""
    if _SHELL_SYNTAX.search(command):
        return None
    try:
        words = shlex.split(command)
    except ValueError:
        return None
    if words[:2] == ["uv", "run"]:
        words = words[2:]
    if words[:1] in (["python"], ["python3"]) and words[1:2] == ["-m"] and words[2:3] and words[2] in _PYTHON_MODULES:
        words = words[2:]
    for form in _FORMS:
        if tuple(words[: len(form.words)]) != form.words:
            continue
        rest = words[len(form.words) :]
        if all(re.fullmatch(form.flags, w) or (form.paths and ordinary_path(w, cwd)) for w in rest):
            return form.spoken
    return None

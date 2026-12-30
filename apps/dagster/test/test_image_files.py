"""Every file a product's build reads from the repo is in the de-apps image.

The runner runs builds from the image's copy of the repo, and the image holds only what
apps/docker/Dockerfile.dockerignore allowlists; the local stack mounts the whole repo over it, so
a file the allowlist leaves out works locally and fails on Azure (root bash/ did, for PLUTO).

This follows what each products/*/recipe*.yml runs: its commands (`bash x.sh`, `./x.sh`,
`python x.py`, `python -m pkg.mod`, `psql --file x.sql`, Python commands' modules), what those
scripts source or run in turn (`source`/`.`, `run_sql_file`, with `$(pwd)`, `$0`'s folder and
simple variables resolved, following `cd`), and the package section's `layout` CSVs. It parses
shell lines, not shell: a path built in a way it doesn't follow is skipped, not guessed at.
"""

import os
import re
import shlex
from dataclasses import dataclass, field
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[3]
DOCKERIGNORE = REPO / "apps" / "docker" / "Dockerfile.dockerignore"
IMAGE_REPO = "/app/data-engineering"


### Dockerignore matching, as Docker does it: patterns in order, the last match wins, and a
# pattern that matches a folder matches everything under it.
def _pattern_regex(pattern: str) -> re.Pattern:
    out, i = "", 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out, i = out + "(?:.*/)?", i + 3
        elif pattern.startswith("**", i):
            out, i = out + ".*", i + 2
        elif pattern[i] == "*":
            out, i = out + "[^/]*", i + 1
        elif pattern[i] == "?":
            out, i = out + "[^/]", i + 1
        else:
            out, i = out + re.escape(pattern[i]), i + 1
    return re.compile(f"^{out}$")


def dockerignore_rules(text: str) -> list[tuple[bool, re.Pattern]]:
    """(excludes, pattern) per line, in order."""
    rules = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        excludes = not line.startswith("!")
        pattern = os.path.normpath(line.lstrip("!").strip()).lstrip("/")
        rules.append((excludes, _pattern_regex(pattern)))
    return rules


def in_image(path: str, rules: list[tuple[bool, re.Pattern]]) -> bool:
    """Whether the repo-relative `path` is copied into the image."""
    parts = path.split("/")
    prefixes = ["/".join(parts[: i + 1]) for i in range(len(parts))]
    excluded = False
    for excludes, regex in rules:
        if any(regex.match(p) for p in prefixes):
            excluded = excludes
    return not excluded


### What recipes reference
@dataclass(frozen=True)
class Ref:
    path: Path  # absolute
    via: str  # where it's referenced, for messages


# $(dirname "$(readlink -f "$0")"), $(dirname "$0"), $(cd "$(dirname "$0")" && pwd): the
# running script's folder.
_DIRNAME = (
    r"""\$\(\s*dirname\s+"?(?:\$\(\s*(?:readlink|realpath)(?:\s+-f)?\s+"?\$0"?\s*\)"""
    r"""|\$0)"?\s*\)"""
)
_SCRIPT_DIR = re.compile(rf"""\$\(\s*cd\s+"?{_DIRNAME}"?\s*&&\s*pwd\s*\)|{_DIRNAME}""")
_ASSIGNMENT = re.compile(r"^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")
_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)")
_SEPARATORS = {"&&", "||", ";", "|", "(", ")", "&"}


@dataclass
class _Context:
    repo: Path
    cwd: Path
    script: Path | None  # $0
    vars: dict[str, str] = field(default_factory=dict)


def _expand(word: str, ctx: _Context) -> str | None:
    """`word` with $(pwd), $0's folder and known variables filled in; None if anything else
    is left to the shell."""
    word = word.replace("$(pwd)", str(ctx.cwd)).replace("${PWD}", str(ctx.cwd))
    word = word.replace("$PWD", str(ctx.cwd))
    if ctx.script is not None:
        word = _SCRIPT_DIR.sub(str(ctx.script.parent), word)
    word = _VAR.sub(lambda m: ctx.vars.get(m.group(1) or m.group(2), m.group(0)), word)
    return None if "$" in word or "`" in word else word.strip("\"'")


def _resolve(word: str, ctx: _Context) -> Path | None:
    expanded = _expand(word, ctx)
    if not expanded:
        return None
    if expanded.startswith(IMAGE_REPO + "/"):
        expanded = str(ctx.repo / expanded.removeprefix(IMAGE_REPO + "/"))
    return Path(os.path.normpath(ctx.cwd / expanded))


def _module(module: str, root: Path) -> Path | None:
    """A module's file under `root`, or None if it's installed (dcpy, pytest, ...)."""
    base = root / module.replace(".", "/")
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _segments(line: str) -> list[list[str]]:
    """A shell line as commands (lists of words), split at &&, ||, ;, | and parentheses; each
    parenthesis is a segment of its own."""
    # Command substitutions would be split at their parentheses: keep them whole.
    subs: list[str] = []

    def hide(m: re.Match) -> str:
        subs.append(m.group(0))
        return f"__SUB{len(subs) - 1}__"

    hidden = line
    for _ in range(3):  # nested ones, innermost first
        hidden = re.sub(r"\$\([^()]*\)", hide, hidden)
    lexer = shlex.shlex(hidden, posix=False, punctuation_chars=";&|()")
    lexer.whitespace_split = True
    try:
        words = list(lexer)
    except ValueError:  # unbalanced quotes: a multi-line string
        return []

    def show(word: str) -> str:
        for _ in range(3):
            word = re.sub(r"__SUB(\d+)__", lambda m: subs[int(m.group(1))], word)
        return word

    # Subshell parentheses are kept, as segments of their own, so a `cd` in one can be undone.
    segments, current = [], []
    for word in words:
        if word in _SEPARATORS or set(word) <= set(";&|()"):
            segments.append(current)
            segments += [[p] for p in word if p in "()"]
            current = []
        else:
            current.append(show(word))
    segments.append(current)
    return [s for s in segments if s]


def _lines(text: str) -> list[str]:
    """Logical lines: continuations joined, comments dropped."""
    joined = re.sub(r"\\\n", " ", text)
    return [line for line in joined.splitlines() if line.strip() and not line.lstrip().startswith("#")]  # fmt: skip


class _Refs:
    def __init__(self):
        self.refs: list[Ref] = []
        self._seen: set[tuple[Path, Path, Path | None]] = set()

    def add(self, path: Path | None, via: str) -> Path | None:
        if path is not None:
            self.refs.append(Ref(path, via))
        return path

    def script(self, path: Path, ctx: _Context, via: str, *, sourced: bool) -> None:
        """A script run (its own $0 and variables) or sourced (the caller's). A sourced file is
        a library: a `cd` in it is in a function, so it doesn't move the caller."""
        if path.suffix not in ("", ".sh", ".bash") or not path.is_file():
            return
        key = (path, ctx.cwd, ctx.script)
        if key in self._seen:
            return
        self._seen.add(key)
        if sourced:
            inner = _Context(ctx.repo, ctx.cwd, ctx.script, ctx.vars)
        else:
            inner = _Context(ctx.repo, ctx.cwd, path, dict(ctx.vars))
        for line in _lines(path.read_text(errors="replace")):
            self.shell(line, inner, f"{via} -> {path.relative_to(ctx.repo)}")

    def shell(self, line: str, ctx: _Context, via: str) -> None:
        subshells: list[Path] = []
        for words in _segments(line):
            if words == ["("]:
                subshells.append(ctx.cwd)
                continue
            if words == [")"]:
                ctx.cwd = subshells.pop() if subshells else ctx.cwd
                continue
            if len(words) == 1 and (m := _ASSIGNMENT.match(words[0])):
                value = _expand(m.group(2), ctx)
                if value is not None:
                    ctx.vars[m.group(1)] = value
                continue
            while words and "=" in words[0] and not words[0].startswith(("-", "/")):
                words = words[1:]  # FOO=bar cmd
            if not words:
                continue
            cmd, args = words[0], words[1:]
            match cmd:
                case "cd" if args and (target := _resolve(args[0], ctx)):
                    ctx.cwd = target
                case "source" | "." if args:
                    if path := self.add(_resolve(args[0], ctx), via):
                        self.script(path, ctx, via, sourced=True)
                case "bash" | "sh":
                    script = next((a for a in args if not a.startswith("-")), None)
                    if script and (path := self.add(_resolve(script, ctx), via)):
                        self.script(path, ctx, via, sourced=False)
                case "python" | "python3":
                    if args[:1] == ["-m"] and len(args) > 1:
                        self.add(_module(args[1], ctx.cwd), via)
                    elif args and args[0].endswith(".py"):
                        self.add(_resolve(args[0], ctx), via)
                case "run_sql_file" if args:
                    self.add(_resolve(args[0], ctx), via)
                case "psql":
                    for i, arg in enumerate(args):
                        if arg in ("-f", "--file") and i + 1 < len(args):
                            self.add(_resolve(args[i + 1], ctx), via)
                        elif arg.startswith("--file="):
                            self.add(_resolve(arg.removeprefix("--file="), ctx), via)
                case _ if cmd.startswith("./") or ("/" in cmd and cmd.endswith(".sh")):
                    if path := self.add(_resolve(cmd, ctx), via):
                        self.script(path, ctx, via, sourced=False)


def _layouts(node) -> list[str]:
    if isinstance(node, dict):
        found = [v for k, v in node.items() if k == "layout" and isinstance(v, str)]
        return found + [x for v in node.values() for x in _layouts(v)]
    if isinstance(node, list):
        return [x for v in node for x in _layouts(v)]
    return []


def recipe_refs(recipe_path: Path, repo: Path = REPO) -> list[Ref]:
    """The repo files a recipe's build reads (see the module docstring)."""
    product = recipe_path.parent
    recipe = yaml.safe_load(recipe_path.read_text()) or {}
    refs = _Refs()
    name = str(recipe_path.relative_to(repo))
    for stage, config in (recipe.get("stage_config") or {}).items():
        for command in (config or {}).get("commands") or []:
            via = f"{name}: {stage}.{command['name']}"
            if command.get("command_type") == "python":
                refs.add(_module(command["run"].split(":")[0], product), via)
            else:
                refs.shell(command["run"], _Context(repo, product, None), via)
    for layout in _layouts(recipe):
        refs.add(product / layout, f"{name}: layout")
    return refs.refs


def recipes() -> list[Path]:
    return sorted((REPO / "products").glob("*/recipe*.yml"))


### Tests of the checker itself
def test_dockerignore_matching():
    rules = dockerignore_rules("*\n!products\n!bash\n**/target\n**/.env\napps/*/ssl\n")
    assert in_image("products/pluto/pluto_build/02_build.sh", rules)
    assert in_image("bash/utils.sh", rules)
    assert not in_image("README.md", rules)
    assert not in_image("admin/ops/x.py", rules)
    assert not in_image("products/pluto/target/manifest.json", rules)
    assert not in_image("products/pluto/.env", rules)
    assert not in_image(".env", rules)
    assert not in_image("apps/qa/ssl/cert.pem", rules)
    # the last match wins
    assert in_image("x/keep", dockerignore_rules("*\n!x\nx/keep\n!x/keep\n"))


def test_follows_commands_scripts_and_sources(tmp_path):
    files = {
        "bash/utils.sh": "run_sql_file() { :; }\n",
        "products/p/build/02_build.sh": "#!/bin/bash\nsource ./bash/config.sh\nrun_sql_file sql/a.sql\n",
        "products/p/build/bash/config.sh": 'FILE_DIR=$(dirname "$(readlink -f "$0")")\nROOT_DIR="${FILE_DIR}/../../.."\nsource $ROOT_DIR/bash/utils.sh\n',
        "products/p/build/sql/a.sql": "select 1;\n",
        "products/p/scripts/run.sh": "python scripts/x.py --flag\npython -m pkg.mod\n",
        "products/p/scripts/x.py": "",
        "products/p/pkg/mod.py": "",
        "products/p/sql/export.sql": "",
        "products/p/seeds/layout.csv": "",
        "products/p/cmds.py": "",
    }
    for path, text in files.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text(text)
    recipe = tmp_path / "products/p/recipe.yml"
    recipe.write_text(
        yaml.safe_dump(
            {
                "stage_config": {
                    "builds": {
                        "commands": [
                            {"name": "a", "run": "cd build && bash 02_build.sh"},
                            {"name": "b", "run": "./scripts/run.sh"},
                            {"name": "c", "run": 'dbt build --vars "$DBT_VARS"'},
                            {
                                "name": "d",
                                "run": "psql $BUILD_ENGINE --file sql/export.sql",
                            },  # fmt: skip
                            {"name": "e", "run": "cmds:main", "command_type": "python"},
                            {"name": "f", "run": "dcpy.x:y", "command_type": "python"},
                        ]
                    }
                },
                "package": {"files": [{"layout": "seeds/layout.csv"}]},
            }
        )
    )
    found = {str(r.path.relative_to(tmp_path)) for r in recipe_refs(recipe, tmp_path)}
    assert found == {
        "bash/utils.sh",
        "products/p/build/02_build.sh",
        "products/p/build/bash/config.sh",
        "products/p/build/sql/a.sql",
        "products/p/scripts/run.sh",
        "products/p/scripts/x.py",
        "products/p/pkg/mod.py",
        "products/p/sql/export.sql",
        "products/p/seeds/layout.csv",
        "products/p/cmds.py",
    }


def test_old_allowlist_misses_root_bash():
    """Before root bash/ was allowlisted, PLUTO's scripts sourced bash/utils.sh from outside
    the image: this check finds that."""
    text = DOCKERIGNORE.read_text()
    old = dockerignore_rules(re.sub(r"(?m)^!bash\s*$", "", text))
    refs = [r for p in recipes() for r in recipe_refs(p)]
    utils = [r for r in refs if r.path == REPO / "bash" / "utils.sh"]
    assert utils, "no recipe's scripts source bash/utils.sh any more"
    assert not in_image("bash/utils.sh", old)


### The check
@pytest.mark.parametrize("recipe", recipes(), ids=lambda p: str(p.relative_to(REPO)))
def test_recipe_files_are_in_the_image(recipe):
    rules = dockerignore_rules(DOCKERIGNORE.read_text())
    refs = recipe_refs(recipe)
    missing = sorted({f"{r.path} (from {r.via})" for r in refs if not r.path.exists()})
    assert not missing, "Referenced but not in the repo:\n" + "\n".join(missing)
    outside = sorted(
        {
            f"{r.path.relative_to(REPO)} (from {r.via})"
            for r in refs
            if not r.path.is_relative_to(REPO)
            or not in_image(str(r.path.relative_to(REPO)), rules)
        }
    )
    assert not outside, (
        "Not copied into the de-apps image (apps/docker/Dockerfile.dockerignore):\n"
        + "\n".join(outside)
    )

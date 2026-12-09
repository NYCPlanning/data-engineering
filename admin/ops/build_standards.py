# /// script
# requires-python = ">=3.12"
# dependencies = ["pyyaml"]
# ///
"""Generate the build standards table in products/README.md from the repo.

uv run admin/ops/build_standards.py write   # rewrite the table
uv run admin/ops/build_standards.py check   # exit 1 if the table is stale
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
PRODUCTS = ROOT / "products"
WORKFLOWS = ROOT / ".github" / "workflows"
README = PRODUCTS / "README.md"

START = "<!-- build-standards:start -->"
END = "<!-- build-standards:end -->"

# dbt project folders, plus generated ones. A .sql file anywhere else in a
# product is transform logic that dbt doesn't run.
DBT_DIRS = {
    "models",
    "macros",
    "tests",
    "seeds",
    "analyses",
    "snapshots",
    "dbt_packages",
    "target",
    "logs",
}

# Build steps that run through dcpy lifecycle and read the recipe lock file.
# Plan is left out: every product with a recipe already uses it.
LIFECYCLE_STEPS = {
    "load": r"lifecycle builds load load\b",
    "build": r"lifecycle builds build run\b",
    "export": r"lifecycle builds export export\b",
    "upload": r"lifecycle builds build upload\s",
}


def tracked_products() -> list[str]:
    # git, not a directory listing, so untracked local folders don't show up
    out = subprocess.run(
        ["git", "ls-files", "products"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return sorted(
        {line.split("/")[1] for line in out.splitlines() if line.count("/") > 1}
    )


def dbt_status(product: Path) -> str:
    if not (product / "dbt_project.yml").exists():
        return "-"
    models = list((product / "models").rglob("*.sql"))
    if not models:
        return "scaffold"
    other_sql = [
        p
        for p in product.rglob("*.sql")
        if not DBT_DIRS & set(p.relative_to(product).parts)
    ]
    return "partial" if other_sql else "full"


def recipe(product: Path) -> dict | None:
    path = product / "recipe.yml"
    return yaml.safe_load(path.read_text()) if path.exists() else None


def database(product: Path, recipe: dict | None) -> str:
    profiles = product / "profiles.yml"
    if profiles.exists():
        types = {
            output["type"]
            for profile in yaml.safe_load(profiles.read_text()).values()
            for output in profile.get("outputs", {}).values()
        }
        return ", ".join(sorted(types))
    if recipe:
        defaults = recipe.get("inputs", {}).get("dataset_defaults") or {}
        # the recipe model's default destination
        return defaults.get("destination", "postgres")
    return "-"


def lifecycle_steps(name: str) -> str:
    workflows = sorted(WORKFLOWS.glob(f"{name}_build*.yml"))
    if not workflows:
        return "-"
    text = "\n".join(w.read_text() for w in workflows)
    steps = [
        step for step, pattern in LIFECYCLE_STEPS.items() if re.search(pattern, text)
    ]
    if len(steps) == len(LIFECYCLE_STEPS):
        return "all"
    return ", ".join(steps) or "none"


def yes(value: bool) -> str:
    return "y" if value else "-"


def table() -> str:
    rows = [
        "| product | dbt | database | exports in recipe | lifecycle steps | data_issues.md |",
        "|---|---|---|---|---|---|",
    ]
    for name in tracked_products():
        product = PRODUCTS / name
        r = recipe(product)
        rows.append(
            f"| {name} "
            f"| {dbt_status(product)} "
            f"| {database(product, r)} "
            f"| {yes(bool(r and r.get('exports')))} "
            f"| {lifecycle_steps(name)} "
            f"| {yes((product / 'data_issues.md').exists())} |"
        )
    return "\n".join(rows)


def render(readme: str) -> str:
    pattern = re.compile(f"{re.escape(START)}.*?{re.escape(END)}", re.DOTALL)
    if not pattern.search(readme):
        sys.exit(f"{README.relative_to(ROOT)} is missing the {START} and {END} markers")
    return pattern.sub(lambda _: f"{START}\n{table()}\n{END}", readme)


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["write", "check"])
    args = parser.parse_args()

    current = README.read_text()
    updated = render(current)
    if args.command == "write":
        README.write_text(updated)
    elif current != updated:
        sys.exit(
            f"{README.relative_to(ROOT)} is out of date. "
            "Run: uv run admin/ops/build_standards.py write"
        )


if __name__ == "__main__":
    main()

import csv
import os
import re
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pandas as pd
import typer
import yaml
from jinja2 import (
    Environment,
    StrictUndefined,
    TemplateSyntaxError,
    Undefined,
    UndefinedError,
    meta,
)

from dcpy.configuration import PRODUCTS_DIR
from dcpy.connectors import ingest_datastore
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import dataset_versions, product_versions, products, versions
from dcpy.lifecycle.builds import config, recipe_config, utils
from dcpy.lifecycle.builds.connector import (
    get_published_default_connector,
    get_recipes_default_connector,
)
from dcpy.lifecycle.builds.models import (
    ConfigDeclaration,
    InputDataset,
    InputDatasetDefaults,
    Recipe,
    RecipeInputsVersionStrategy,
)
from dcpy.lifecycle.builds.version_index import (
    InputRequest,
    ResolvedInput,
    VersionIndex,
)
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores.models import BuildKey, DraftKey, PublishKey, make_build_id
from dcpy.utils.logging import logger

DEFAULT_RECIPE = "recipe.yml"
# File types an ingest input resolves to at plan time, most preferred first.
RECIPE_FILE_TYPE_PREFERENCE = [
    DatasetType.pg_dump,
    DatasetType.parquet,
    DatasetType.csv,
]

ARTIFACTS = [
    "recipe.lock.yml",
    "build_metadata.json",
    "source_data_versions.csv",
]


def get_recipe_template_variables(recipe_path: Path) -> list[str]:
    """Extract Jinja2 template variables from a recipe file.

    Uses Jinja2's meta.find_undeclared_variables to parse the recipe
    and find all template variables that need to be provided.

    Args:
        recipe_path: Path to the recipe.yml file

    Returns:
        Sorted list of template variable names found in the recipe

    Example:
        >>> vars = get_recipe_template_variables(Path("recipe.yml"))
        >>> # Returns: ["BUILD_ENGINE_SCHEMA", "BUILD_ENV_BRANCH"]
    """
    with open(recipe_path, "r") as f:
        recipe_text = f.read()

    env = Environment()
    parsed_content = env.parse(recipe_text)
    jinja_vars = meta.find_undeclared_variables(parsed_content)

    return sorted(jinja_vars)


class PreserveUndefined(Undefined):
    """Jinja2 Undefined that preserves template syntax as YAML-safe strings.

    This allows parsing recipes with Jinja2 templates without rendering them.
    Templates like {{ VAR }} are preserved as strings in the parsed recipe.
    """

    def __str__(self):
        # Return the template as a single-quoted string so YAML parses it as a string literal
        # This prevents YAML from trying to interpret {{ }} as a flow mapping
        return f"'{{{{ {self._undefined_name} }}}}'"


def freshest_version(connector, key: str, *, source: str = "") -> str:
    """The highest eligible archived version of `key` by version order, from the connector's
    listing (dataset_versions.freshest: unparseable versions and those in another scheme are
    skipped)."""
    return dataset_versions.freshest(connector, key, source=source)


def resolve_version(recipe: Recipe) -> str:
    match recipe.version_strategy:
        case None:
            raise Exception("No version or version_strategy provided")
        case versions.SimpleVersionStrategy.today:
            return versions.generate_today().label
        case versions.SimpleVersionStrategy.first_of_month:
            return versions.generate_first_of_month().label
        case versions.SimpleVersionStrategy.bump_latest_release:
            previous_version = freshest_version(
                get_published_default_connector(), recipe.product
            )
            return versions.bump(
                previous_version=previous_version,
                bump_type=recipe.version_type,
            ).label
        case versions.BumpLatestRelease() as bump:
            previous_version = freshest_version(
                get_published_default_connector(), recipe.product
            )
            return versions.bump(
                previous_version=previous_version,
                bump_type=recipe.version_type,
                bump_by=bump.bump_latest_release,
            ).label
        case versions.PinToSourceDataset():
            dataset = recipe.version_strategy.pin_to_source_dataset
            inputs_by_name = {d.id: d for d in recipe.inputs.datasets}
            if dataset not in inputs_by_name:
                raise ValueError(
                    f"Cannot pin build version to dataset '{dataset}' as it is not an input dataset"
                )
            input = inputs_by_name[dataset]
            if not input.version and (
                input.version_env_var
                or (
                    recipe.inputs.missing_versions_strategy
                    == RecipeInputsVersionStrategy.copy_freshest_release
                )
            ):
                raise ValueError(
                    "To use 'pin to source dataset' version strategy, source input dataset must either be freshest or explicit version"
                )
            if input.version and input.version != versions.FRESHEST:
                return input.version
            source = input.source or get_recipes_default_connector().conn_type
            return freshest_version(connectors[source], dataset, source=source)


def _pin_source_dataset(recipe: Recipe) -> None:
    """The input a recipe pins its version to takes the build's version when it names none
    itself, so a build launched with a version reads that version of it."""
    if not isinstance(recipe.version_strategy, versions.PinToSourceDataset):
        return
    for ds in recipe.inputs.datasets:
        if (
            ds.id == recipe.version_strategy.pin_to_source_dataset
            and ds.version in (None, versions.FRESHEST)
            and ds.version_env_var is None
        ):
            ds.version = recipe.version


def _merge_base_recipe_inputs(
    recipe: Recipe, recipe_path: Path, vars: dict[str, str] | None
) -> None:
    # merge in base recipe inputs, exports, package and stage_config. A child that declares
    # its own `dataset_defaults` applies them to inherited datasets too (the base's defaults
    # aren't applied first).
    if recipe.base_recipe is None:
        return
    defaults = recipe.inputs.dataset_defaults
    inherit_defaults = defaults is not None and bool(defaults.model_fields_set)
    base_recipe = recipe_from_yaml(
        recipe_path.parent / recipe.base_recipe,
        vars=vars,
        apply_defaults=not inherit_defaults,
        version=recipe.version,
    )

    # keyed on (id, import_as): one dataset (e.g. a multi-layer GDB) can be imported many times
    input_dataset_keys = {(d.id, d.import_as) for d in recipe.inputs.datasets}
    for base_ds in base_recipe.inputs.datasets:
        if (base_ds.id, base_ds.import_as) not in input_dataset_keys:
            recipe.inputs.datasets.append(base_ds)
    if inherit_defaults:
        _apply_recipe_defaults(recipe)

    # exports: fields the child sets override the base's, field by field, so a child can
    # change e.g. how layers are packaged while keeping the base's list of datasets
    if base_recipe.exports is not None:
        if recipe.exports is None:
            recipe.exports = base_recipe.exports
        else:
            recipe.exports = base_recipe.exports.model_copy(
                update={
                    f: getattr(recipe.exports, f)
                    for f in recipe.exports.model_fields_set
                }
            )
    # package: the child's section, if it has one, replaces the base's whole (its files
    # are one list, and `defaults` already applied to them)
    if recipe.package is None:
        recipe.package = base_recipe.package
    if "publish" not in recipe.model_fields_set:
        recipe.publish = base_recipe.publish
    # stage_config: per stage, the child's entry (if any) replaces the base's
    recipe.stage_config = {**base_recipe.stage_config, **recipe.stage_config}
    # config: per key, the child's declaration replaces the base's
    if "config" in base_recipe.model_fields_set:
        recipe.config = {**base_recipe.config, **recipe.config}


def _resolve_config(
    recipe: Recipe, recipe_path: Path, overrides: Mapping[str, Any] | None
) -> None:
    """Resolve the build config into `recipe.resolved_config`. Only a recipe with a
    `config:` section (its own or its base's) gets one, and gets its dbt vars checked."""
    if "config" not in recipe.model_fields_set:
        if overrides:
            recipe_config.validate_overrides({}, overrides)
        return
    dbt_vars = recipe_config.dbt_vars(recipe_path.parent)
    if dbt_vars is not None:
        recipe_config.check_dbt_vars(recipe.config, dbt_vars)
    recipe.resolved_config = recipe_config.resolve(recipe.config, overrides)
    changed = recipe_config.non_defaults(recipe.config, recipe.resolved_config)
    logger.info(f"Build config: {len(recipe.config)} key(s), non-default: {changed}")


def _resolve_from_index(
    version_index: VersionIndex | None, datasets: list[InputDataset]
) -> dict[int, ResolvedInput]:
    """Inputs from ingest datastores that the index can answer for, keyed by id() of the input.
    The index is asked once per source (the connector's registry name); a source it has nothing
    for, or fails on, is read from the bucket. Empty without an index."""
    if version_index is None:
        return {}
    by_source: dict[str, list[InputDataset]] = {}
    for ds in datasets:
        if ds.source and ds.version and _is_ingest_datastore(ds.source):
            by_source.setdefault(ds.source, []).append(ds)
    resolved: dict[int, ResolvedInput] = {}
    for source, inputs in by_source.items():
        started = time.monotonic()
        try:
            results = version_index.resolve(
                source,
                [
                    InputRequest(key=ds.id, version=ds.version, file_type=ds.file_type)
                    for ds in inputs
                    if ds.version
                ],
                RECIPE_FILE_TYPE_PREFERENCE,
            )
        except Exception as e:
            logger.warning(
                f"Version index unavailable for {source}, resolving its inputs from the "
                f"bucket: {e}"
            )
            continue
        assert len(results) == len(inputs), "The version index must answer every input"
        found = {id(ds): r for ds, r in zip(inputs, results, strict=True) if r}
        resolved.update(found)
        logger.info(
            f"Resolved {len(found)} of {len(inputs)} {source} input(s) from the version "
            f"index in {time.monotonic() - started:.2f}s, the rest from the bucket"
        )
    return resolved


def _is_ingest_datastore(source: str) -> bool:
    """Only ingest archives have what the index answers (file type, name, archive date, url).
    An unknown source is left to the bucket path, which raises the usual error."""
    try:
        return isinstance(connectors[source], ingest_datastore.Connector)
    except Exception:
        return False


def _reject_acl(recipe_path: Path) -> None:
    """A product's recipe can't set `acl`: nothing written anywhere is public now.

    Recipe itself ignores the key, so lock files and build metadata archived with it
    still load. A recipe being planned is ours to fix, so it's an error here.
    """
    if re.search(r"^acl\s*:", recipe_path.read_text(encoding="utf-8"), re.MULTILINE):
        raise ValueError(
            f"{recipe_path} sets `acl`, which is no longer supported: remove it."
        )


def plan_recipe(
    recipe_path: Path,
    version: str | None = None,
    vars: dict[str, str] | None = None,
    build_name: str | None = None,
    branch: str | None = None,
    env_vars: dict[str, str] | None = None,
    version_index: VersionIndex | None = None,
    config_overrides: Mapping[str, Any] | None = None,
) -> Recipe:
    """Plan recipe versions and file types for a product.

    Similar to pip freeze, determines recipe versions and file types to use for a build.
    A base_recipe may be specified, in which case it's important to note that
    the missing versions strategy will be applied AFTER the recipe inputs are
    merged with the base.

    Args:
        recipe_path: Path to the recipe.yml file
        version: Optional version to use for the build
        vars: Optional dict of template variables to use instead of BUILD_ENV_* environment
              variables. All vars or none approach - if provided, environment variables are
              not used for templating.
        build_name: Optional build id (`{timestamp}-{version}`). If not provided, one is
                   made from the planned version and the current time.
        branch: Optional branch name (e.g., "main", "fix-bug").
               If provided, sets recipe.branch.
        env_vars: Optional dict of environment variables to add to recipe.env
                 (e.g., BUILD_ENGINE_SCHEMA, BUILD_ENGINE_DB).
        version_index: Optional index of archived versions to resolve recipes inputs from
                 before reading the bucket (see dcpy.lifecycle.builds.version_index).
        config_overrides: Optional overrides of the recipe's declared build config
                 (dcpy.lifecycle.builds.recipe_config). Unknown keys and wrong types raise.
    """
    _reject_acl(recipe_path)
    # `{{ version }}` (e.g. in a package filename) renders with the build's version. When
    # it isn't given and the recipe has no literal `version:`, the version is resolved from
    # a first read, where `{{ version }}` renders as a placeholder, and the recipe is read
    # again with it.
    recipe: Recipe = recipe_from_yaml(
        recipe_path, vars=vars, version=version, unresolved_version=_UNRESOLVED_VERSION
    )

    # Determine the recipe version
    if version:
        recipe.version = version
    elif recipe.version is None:
        recipe.version = resolve_version(recipe)
    if not version and "version" in get_recipe_template_variables(recipe_path):
        resolved_version = recipe.version
        recipe = recipe_from_yaml(recipe_path, vars=vars, version=resolved_version)
        recipe.version = resolved_version
    assert recipe.version is not None, "a recipe's version is resolved by now"
    # The version has to be in the product's declared scheme (its product metadata's
    # version_scheme), whether a strategy produced it or it was given.
    product_versions.validate_version(recipe.product, recipe.version)

    # Add computed environment variables
    recipe.env["VERSION"] = recipe.version

    if recipe.version_type is not None:
        recipe.env["VERSION_TYPE"] = recipe.version_type.value

    # Set branch from parameter if provided
    if branch:
        recipe.branch = branch
        logger.info(f"Set branch from parameter: {branch}")

    # The build id: `{timestamp}-{version}`, assigned here. Upload and the build directory
    # read it from the lock file.
    recipe.build_name = build_name or make_build_id(recipe.version)
    logger.info(f"Build id: {recipe.build_name}")

    # Determine previous version
    if "VERSION_PREV" not in recipe.env:
        try:
            previous_recipe = utils.get_previous_version(
                product=recipe.product, version=recipe.version
            )
            logger.info(
                f"Previous version of {recipe.product}: {previous_recipe.label} ({previous_recipe})"
            )
            recipe.env["VERSION_PREV"] = previous_recipe.label
        except (
            LookupError,
            ValueError,
            TypeError,
        ) as e:  # versions not found, or don't parse correctly
            logger.error(f"Error: {e}")

    # Add additional environment variables if provided
    if env_vars:
        recipe.env.update(env_vars)
        logger.info(f"Added env_vars to recipe.env: {env_vars}")

    # Add env vars to environ so they can be accessed during planning
    logger.info(f"Export envars: {recipe.env}")
    os.environ.update(recipe.env)

    _merge_base_recipe_inputs(recipe, recipe_path, vars)
    _resolve_config(recipe, recipe_path, config_overrides)
    _pin_source_dataset(recipe)

    # Fill in omitted versions
    previous_versions = {}
    if (
        recipe.inputs.missing_versions_strategy
        == RecipeInputsVersionStrategy.copy_freshest_release
    ):
        previous_versions = utils.get_source_data_versions(
            PublishKey(
                recipe.product,
                freshest_version(get_published_default_connector(), recipe.product),
            )
        ).to_dict()["version"]

    # The version each input asks for: pinned, from a var, the last release's, or freshest.
    for ds in recipe.inputs.datasets:
        assert ds.source, f"Cannot import a dataset without a resolved source: {ds}"
        if ds.version is None:
            if ds.version_env_var is not None:
                # Use provided vars if available, otherwise fall back to environment
                version = (
                    vars.get(ds.version_env_var)
                    if vars is not None
                    else os.getenv(ds.version_env_var)
                )
                if version is None:
                    var_source = (
                        "provided vars" if vars is not None else "environment variables"
                    )
                    raise Exception(
                        f"Dataset {ds.id} requires version var '{ds.version_env_var}' in {var_source}"
                    )
                ds.version = version
            elif (
                recipe.inputs.missing_versions_strategy
                == RecipeInputsVersionStrategy.copy_freshest_release
            ):
                ds.version = previous_versions[ds.id]
            else:
                ds.version = versions.FRESHEST

    indexed = _resolve_from_index(version_index, recipe.inputs.datasets)

    for ds in recipe.inputs.datasets:
        assert ds.source and ds.version
        connector = connectors[ds.source]
        resolved = indexed.get(id(ds))
        if resolved:
            ds.version = resolved.version
            ds.file_type = ds.file_type or resolved.file_type
            ds.name = resolved.name
            ds.archive_date = resolved.archive_date
            ds.url = resolved.url
            continue

        was_freshest = ds.version == versions.FRESHEST
        if was_freshest:
            logger.info(f"Querying versions for {connector.conn_type}")
            ds.version = freshest_version(connector, ds.id, source=ds.source)
        assert ds.version, f"No version resolved for {ds.id}"

        if was_freshest and isinstance(connector, ingest_datastore.Connector):
            problem = dataset_versions.missing_file_type(
                connector,
                ds.id,
                ds.version,
                file_type=ds.file_type,
                preferences=RECIPE_FILE_TYPE_PREFERENCE,
                source=ds.source,
            )
            if problem:
                raise FileNotFoundError(
                    f"Freshest version of input {ds.id} can't be loaded: {problem}. "
                    "Pin a version, or archive the file type."
                )

        # Ingest archive details, from whichever archive the source names
        # (e.g. edm.recipes.datasets, or do.edm.recipes.datasets for DigitalOcean's).
        if isinstance(connector, ingest_datastore.Connector):
            # Hack for now, to accomodate existing file types
            ds.file_type = ds.file_type or connector.get_preferred_file_type(
                ds.id, ds.version, RECIPE_FILE_TYPE_PREFERENCE
            )
            ds.name = connector.get_name(ds.id, ds.version)
            archive_dt = connector.get_archive_date(ds.id, ds.version)
            ds.archive_date = archive_dt.date() if archive_dt else None
            ds.url = connector.get_url(ds.id, ds.version)

    _resolve_stage_config_values(recipe, vars)
    return recipe


def _resolve_stage_config_values(
    recipe: Recipe, vars: dict[str, str] | None = None
) -> None:
    """Resolve any unresolved conf values (e.g. from the environment or provided vars)."""
    for conf in recipe.get_unresolved_stage_config_values():
        if "env" in conf.value_from:
            env_var = conf.value_from["env"]
            # Use provided vars if available, otherwise fall back to environment
            if vars is not None:
                if env_var not in vars:
                    raise Exception(f"build.plan requires missing var: {env_var}")
                conf.value = vars[env_var]
            else:
                if env_var not in os.environ:
                    raise Exception(f"build.plan requires missing env var: {env_var}")
                conf.value = os.environ[env_var]


# What a build from another build's output takes from the current recipe (plan_from_build):
# how to package, QA, upload and publish. Everything else in its lock file made the output.
FROM_CURRENT_RECIPE = ("package", "stage_config", "publish")


def plan_from_build(
    source: Recipe, recipe_path: Path, build_name: str | None = None
) -> Recipe:
    """The lock file of a new build of an earlier build's transform output
    (dcpy.lifecycle.builds.run.from_build): the earlier build's lock file, which made the output
    (its version, inputs, config, env and exports), with the current recipe's `package` section
    and `stage_config` (FROM_CURRENT_RECIPE), and a new build id. A package entry naming a table
    the earlier build didn't export fails here."""
    assert source.version, "A lock file has a version"
    current = recipe_from_yaml(recipe_path, version=source.version)
    if current.product != source.product:
        raise ValueError(
            f"{recipe_path} is {current.product}'s recipe, not {source.product}'s"
        )
    _resolve_stage_config_values(current)
    planned = source.model_dump(mode="json")
    current_fields = current.model_dump(mode="json", include=set(FROM_CURRENT_RECIPE))
    planned.update(current_fields)
    planned["build_name"] = build_name or make_build_id(source.version)
    recipe = Recipe.model_validate(planned)
    logger.info(f"Build id: {recipe.build_name}, from build {source.build_name}")
    return recipe


def _apply_recipe_defaults(recipe: Recipe):
    recipe.inputs.dataset_defaults = (
        recipe.inputs.dataset_defaults or InputDatasetDefaults()
    )
    for ds in recipe.inputs.datasets:
        ds.preprocessor = ds.preprocessor or recipe.inputs.dataset_defaults.preprocessor
        ds.file_type = ds.file_type or recipe.inputs.dataset_defaults.file_type
        ds.destination = ds.destination or recipe.inputs.dataset_defaults.destination
        ds.source = ds.source or recipe.inputs.dataset_defaults.source
        ds.load_engine = ds.load_engine or recipe.inputs.dataset_defaults.load_engine


# What `{{ version }}` renders as while planning resolves the version
_UNRESOLVED_VERSION = "__unresolved_version__"


def _top_level_version(raw_content: str) -> str | None:
    """The recipe's top-level literal `version:` (None if absent or templated)."""
    m = re.search(r"^version:[ \t]*['\"]?([^\s'\"#{]+)", raw_content, re.MULTILINE)
    return m.group(1) if m else None


def recipe_from_yaml(
    path: Path,
    render_templates: bool = True,
    vars: dict[str, str] | None = None,
    apply_defaults: bool = True,
    version: str | None = None,
    unresolved_version: str | None = None,
) -> Recipe:
    """Import a recipe file from yaml, and validate schema.

    Supports Jinja2 template variables that are rendered from environment variables
    or directly provided vars.
    For security, only environment variables with the BUILD_ENV_* or BUILD_ENGINE_*
    prefixes are exposed to templates to prevent accidental exposure of secrets.
    Non-templated recipes are processed normally without errors.

    Args:
        path: Path to the recipe.yml file
        render_templates: If True, render Jinja2 templates from vars or BUILD_ENV_*/BUILD_ENGINE_* vars.
                         If False, preserve templates as strings (for DAG generation).
        vars: Optional dict of template variables. If provided, these are used instead
              of BUILD_ENV_*/BUILD_ENGINE_* environment variables. All vars or none approach.
        version: Optional version override. Either this or the recipe's own top-level
                 literal `version:` is exposed to templates as `{{ version }}`, so
                 version-bearing values (e.g. export filenames) are set once.
        unresolved_version: What `{{ version }}` renders as when neither gives a version
                 (planning's first read, before it resolves the version); default: an error.

    Returns:
        Recipe object with schema validated
    """
    with open(path, "r", encoding="utf-8") as f:
        raw_content = f.read()

    # Render Jinja2 templates
    rendered_content = raw_content
    if render_templates:
        # Use provided vars if available, otherwise fall back to BUILD_ENV_* and BUILD_ENGINE_* from environment
        if vars is not None:
            build_env_vars = vars
        else:
            # Filter environment variables to only BUILD_ENV_* and BUILD_ENGINE_* for security
            # This prevents secrets from being accidentally exposed in recipes
            build_env_vars = {
                key: value
                for key, value in os.environ.items()
                if key.startswith("BUILD_ENV_") or key.startswith("BUILD_ENGINE_")
            }

        template_version = (
            version or _top_level_version(raw_content) or unresolved_version
        )
        if template_version and "version" not in build_env_vars:
            build_env_vars = {**build_env_vars, "version": template_version}

        # Use StrictUndefined to catch missing variables
        try:
            jinja_env = Environment(undefined=StrictUndefined)
            template = jinja_env.from_string(raw_content)
            rendered_content = template.render(**build_env_vars)
        except UndefinedError as e:
            # Missing template variable - provide clear error
            error_source = (
                "provided vars"
                if vars is not None
                else "BUILD_ENV_* or BUILD_ENGINE_* environment variables"
            )
            raise ValueError(
                f"Recipe template requires variable that is not set in {error_source}: {e}."
            ) from e
        except TemplateSyntaxError as e:
            # Invalid Jinja2 syntax - provide clear error
            raise ValueError(
                f"Recipe contains invalid Jinja2 template syntax at line {e.lineno}: {e.message}"
            ) from e
    else:
        # Preserve templates as strings for DAG generation
        # Use PreserveUndefined to keep {{ VAR }} syntax intact
        try:
            jinja_env = Environment(undefined=PreserveUndefined)
            template = jinja_env.from_string(raw_content)
            rendered_content = template.render()  # No variables provided
        except TemplateSyntaxError as e:
            # Invalid Jinja2 syntax - provide clear error
            raise ValueError(
                f"Recipe contains invalid Jinja2 template syntax at line {e.lineno}: {e.message}"
            ) from e

    # Parse the rendered YAML
    s = yaml.safe_load(rendered_content)
    recipe = Recipe(**s)
    if apply_defaults:
        _apply_recipe_defaults(recipe)
    return recipe


def get_recipe(
    product_path: Path,
    recipe_name: str | None = None,
    render_templates: bool = True,
    vars: dict[str, str] | None = None,
) -> Recipe:
    """Load a recipe file as a pydantic Recipe model.

    Args:
        product_path: Path to the product directory
        recipe_name: Name of the recipe file (e.g., "my-recipe").
                    If None, defaults to "recipe"
        render_templates: If True, render Jinja2 templates from vars or BUILD_ENV_* vars.
                         If False, preserve templates as strings (for DAG generation).
        vars: Optional dict of template variables. If provided, these are used instead
              of BUILD_ENV_* environment variables.

    Returns:
        Recipe pydantic model
    """
    recipe_path = config.get_recipe_path(product_path, recipe_name)
    return recipe_from_yaml(recipe_path, render_templates=render_templates, vars=vars)


def get_recipe_lock(
    product_path: Path,
    recipe_name: str | None = None,
    render_templates: bool = True,
    vars: dict[str, str] | None = None,
) -> Recipe:
    """Load a recipe lockfile as a pydantic Recipe model.

    Args:
        product_path: Path to the product directory
        recipe_name: Name of the recipe file (e.g., "my-recipe").
                    If None, defaults to "recipe"
        render_templates: If True, render Jinja2 templates from vars or BUILD_ENV_* vars.
                         If False, preserve templates as strings (for DAG generation).
        vars: Optional dict of template variables. If provided, these are used instead
              of BUILD_ENV_* environment variables.

    Returns:
        Recipe pydantic model from the lockfile

    Priority:
        1. BUILD_ENV_OUTPUT_DIR/recipe.lock.yml (during builds)
        2. product_path/recipe.lock.yml (backward compatibility)
    """
    import os

    # Priority: BUILD_ENV_OUTPUT_DIR/recipe.lock.yml > product_path/recipe.lock.yml
    if "BUILD_ENV_OUTPUT_DIR" in os.environ:
        build_dir_recipe = Path(os.environ["BUILD_ENV_OUTPUT_DIR"]) / "recipe.lock.yml"
        if build_dir_recipe.exists():
            recipe_lock_path = build_dir_recipe
        else:
            # Fall back to product directory if not found in build directory
            recipe_lock_path = config.get_recipe_lock_path(product_path, recipe_name)
    else:
        recipe_lock_path = config.get_recipe_lock_path(product_path, recipe_name)

    return recipe_from_yaml(
        recipe_lock_path, render_templates=render_templates, vars=vars
    )


def generate_lock_file(
    recipe_file: Path, recipe: Recipe, output_path: Path | None = None
) -> Path:
    if output_path:
        # Use explicit output path if provided
        # Resolve relative paths to absolute paths
        lock_file = output_path.resolve()
        lock_file.parent.mkdir(parents=True, exist_ok=True)
    elif "BUILD_ENV_OUTPUT_DIR" in os.environ:
        # Use BUILD_ENV_OUTPUT_DIR if set (for build environments)
        build_output_dir = Path(os.environ["BUILD_ENV_OUTPUT_DIR"])
        build_output_dir.mkdir(parents=True, exist_ok=True)
        lock_file = build_output_dir / "recipe.lock.yml"
    elif recipe.build_name:
        # New approach: Use plan directory
        from dcpy.lifecycle.config import get_plan_dir

        plan_dir = get_plan_dir(recipe.product, recipe.build_name)
        plan_dir.mkdir(parents=True, exist_ok=True)
        lock_file = plan_dir / "recipe.lock.yml"
    else:
        # Backward compatibility: Write to product directory
        lock_file = recipe_file.parent / f"{recipe_file.stem}.lock.yml"

    with open(lock_file, "w", encoding="utf-8") as f:
        logger.info(f"Writing recipe lockfile to {str(lock_file.absolute())}")
        yaml.dump(recipe.model_dump(mode="json"), f)
    return lock_file


def plan(
    recipe_file: Path,
    version: str | None = None,
    build_name: str | None = None,
    branch: str | None = None,
    env_vars: dict[str, str] | None = None,
    output_path: Path | None = None,
    version_index: VersionIndex | None = None,
    config_overrides: Mapping[str, Any] | None = None,
) -> Path:
    logger.info(f"Planning recipe from {recipe_file}")
    recipe = plan_recipe(
        recipe_file,
        version,
        build_name=build_name,
        branch=branch,
        env_vars=env_vars,
        version_index=version_index,
        config_overrides=config_overrides,
    )
    lock_file = generate_lock_file(recipe_file, recipe, output_path=output_path)
    return lock_file


def request_recipe_path(
    request: BuildRequest, products_dir: Path = PRODUCTS_DIR
) -> Path:
    """The recipe file a build request names."""
    return products_dir / request.product / f"{request.recipe_file}.yml"


def plan_request(
    request: BuildRequest,
    *,
    products_dir: Path = PRODUCTS_DIR,
    output_path: Path | None = None,
    version_index: VersionIndex | None = None,
) -> Path:
    """Plan the build a launch request names."""
    return plan(
        request_recipe_path(request, products_dir),
        request.version,
        output_path=output_path,
        version_index=version_index,
        config_overrides=request.config,
    )


def declared_config(recipe_path: Path) -> dict[str, ConfigDeclaration] | None:
    """The recipe's build config declarations, its base recipe's merged in (the child's
    winning). None when neither has a `config:` section.

    Read without planning, e.g. by a launcher: template variables render empty, and only
    `base_recipe` and `config` are read."""
    # Jinja's default Undefined renders as "", so no variables are needed.
    rendered = Environment().from_string(recipe_path.read_text(encoding="utf-8"))
    data = yaml.safe_load(rendered.render()) or {}
    declared = None
    if data.get("base_recipe"):
        declared = declared_config(recipe_path.parent / data["base_recipe"])
    if "config" in data:
        own = {
            key: ConfigDeclaration.model_validate(value)
            for key, value in (data["config"] or {}).items()
        }
        declared = {**(declared or {}), **own}
    return declared


def check_request_config(
    request: BuildRequest, products_dir: Path | None = None
) -> dict[str, ConfigDeclaration] | None:
    """Validate a build request's config against its recipe (recipe_config.ConfigError on an
    unknown key or a wrong type). Returns the recipe's declarations, or None when the recipe
    file isn't here to check against: then planning is the first to validate it."""
    recipe_path = request_recipe_path(request, products_dir or PRODUCTS_DIR)
    if not recipe_path.exists():
        return None
    declared = declared_config(recipe_path) or {}
    recipe_config.validate_overrides(declared, request.config)
    return declared


def normalize_request_config(
    request: BuildRequest, products_dir: Path | None = None
) -> BuildRequest:
    """The request with its config as the recipe declares it: each value as its declared type,
    and values equal to their default dropped, so `{}` and a spelled-out default are the same
    request. As given when the recipe isn't here to read."""
    if not request.config:
        return request
    declared = check_request_config(request, products_dir)
    if declared is None:
        return request
    config = recipe_config.non_defaults(
        declared, recipe_config.coerce(declared, request.config)
    )
    return request.model_copy(update={"config": config})


def request_config_is_custom(
    request: BuildRequest, products_dir: Path | None = None
) -> bool:
    """Whether the request sets any config key to other than its default. Without the
    recipe to compare against, any config counts."""
    return bool(normalize_request_config(request, products_dir).config)


def write_source_data_versions(recipe_file: Path):
    source_data_versions_path = recipe_file.parent / "source_data_versions.csv"
    logger.info(f"Writing source data versions to {source_data_versions_path}")
    recipe = recipe_from_yaml(recipe_file)
    datasets = recipe.inputs.datasets

    unresolved_versions = [x for x in datasets if not x.is_resolved]
    if unresolved_versions:
        exception = (
            "Recipe has unresolved versions! Can't write source "
            + f"data versions {unresolved_versions}"
        )
        logger.error(exception)
        raise Exception(exception)

    header = ["schema_name", "dataset_name", "v", "file_type", "archive_date", "url"]
    with open(source_data_versions_path, "w", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=header)
        writer.writeheader()
        writer.writerows(
            {
                "schema_name": x.id,
                "dataset_name": x.name,
                "v": x.version,
                "file_type": x.file_type,
                "archive_date": x.archive_date.isoformat() if x.archive_date else "",
                "url": x.url if x.url else "",
            }
            for x in datasets
        )


def repeat_recipe_from_source_data_versions(
    version: str, source_data_versions: pd.DataFrame, template_recipe: Recipe
) -> Recipe:
    recipe = template_recipe.model_copy()
    recipe.version = version
    version_by_source_data_name = {
        name: row["version"] for name, row in source_data_versions.iterrows()
    }
    for ds in recipe.inputs.datasets:
        if ds.id in version_by_source_data_name:
            ds.version = version_by_source_data_name[ds.id]
        else:
            raise Exception(
                "Dataset found in template recipe not found in historical source data versions, \
                cannot repeat build."
            )

    return recipe


def repeat_build(
    product_key: BuildKey | DraftKey | PublishKey,
    recipe_file: Path | None = None,
    manual_version: str | None = None,
) -> Path:
    connector = get_published_default_connector()

    # Get version string from product_key (handles BuildKey.build, DraftKey/PublishKey.version)
    if isinstance(product_key, BuildKey):
        key_version = product_key.build
    elif hasattr(product_key, "version"):
        key_version = product_key.version  # type: ignore[attr-defined]
    else:
        raise TypeError(f"Unsupported product_key type: {type(product_key)}")

    if connector.resource_exists(
        product_key.product, key_version, "build_metadata.json"
    ):
        # Get file contents and deserialize locally (breaks circular dependency)
        file_contents = utils.get_file_contents(product_key, "build_metadata.json")
        s = yaml.safe_load(file_contents)["recipe"]
        recipe = Recipe(**s)
    elif connector.resource_exists(
        product_key.product, key_version, "source_data_versions.csv"
    ):
        logger.info(
            f"Attempting to repeat recipe for {product_key} from source_data_versions.csv"
        )

        if not (recipe_file and recipe_file.exists()):
            raise ValueError(
                "Recipe file for template must be supplied in if repeating an older build without build_metadata.json"
            )

        if key_version_attr := getattr(product_key, "version", None):
            version = key_version_attr
        elif manual_version:
            version = manual_version
        else:
            raise ValueError(
                "Version must be supplied manually if repeating an older build without build_metadata.json"
            )

        template_recipe = recipe_from_yaml(recipe_file)
        source_data_versions = utils.get_source_data_versions(product_key)
        recipe = repeat_recipe_from_source_data_versions(
            version, source_data_versions, template_recipe
        )

    else:
        raise Exception(
            f"Neither 'build_metadata.json' nor 'source_data_versions.csv' can be found. '{product_key}' cannot be repeated"
        )

    recipe_file = recipe_file or Path(DEFAULT_RECIPE)
    lock_file = generate_lock_file(recipe_file, recipe)
    return lock_file


app = typer.Typer(add_completion=False)


@app.command("recipe")
def _cli_wrapper_plan_recipe(
    recipe_path: Path = typer.Option(
        Path(DEFAULT_RECIPE),
        "--recipe-path",
        "-r",
        help="Path of recipe file to use",
    ),
    version=typer.Option(
        None,
        "--version",
        "-v",
        help="Version of dataset being built",
    ),
    repeat: bool = typer.Option(
        False, "--repeat", help="Repeat specific published build"
    ),
    output_path: Path = typer.Option(
        None,
        "--output-path",
        "-o",
        help="Path to write recipe.lock.yml (default: auto-determined based on build_name)",
    ),
    config_pairs: list[str] = typer.Option(
        [],
        "--config",
        "-c",
        help="Override a key of the recipe's build config, as key=value. Repeatable.",
    ),
):
    # The recipe's directory is the product, wherever the recipe lives.
    request = BuildRequest(
        product=recipe_path.resolve().parent.name,
        version=version,
        recipe_file=recipe_path.name.removesuffix(".yml"),
        config=recipe_config.parse_overrides(
            declared_config(recipe_path) or {}, config_pairs
        )
        if config_pairs
        else {},
    )
    plan(
        recipe_path,
        request.version,
        output_path=output_path,
        config_overrides=request.config,
    )


@app.command("repeat")
def _cli_wrapper_repeat_recipe(
    product: str = typer.Argument(help="Name of the product to build"),
    product_type: str = typer.Option(
        None, "--product-type", "-t", help="Product/build type ('draft' or 'publish')"
    ),
    version_or_build: str = typer.Option(
        None,
        "--version-or-build",
        "-vb",
        help="Unique key for build/draft/publish build, either version or build name, respectively",
    ),
    draft_revision_number: int = typer.Option(
        None,
        "--draft-number",
        "-dn",
        help="If --product-type is 'draft', must provide draft revision number. Otherwise leave this blank",
    ),
    recipe_path: Path = typer.Option(
        Path(DEFAULT_RECIPE),
        "--recipe-path",
        "-r",
        help="Path of recipe file to use. Only needed if attempting to rebuild from older builds without build_metadata.json",
    ),
    manual_version: str = typer.Option(
        None,
        "--manual-version",
        "--mv",
        help="Manually specified version. Only needed if attempting to rebuild and older draft where version cannot be easily determined.",
    ),
):
    # TODO: publishing connector refactor - move get_draft_revision_label to drafts.py
    from dcpy.lifecycle.stores.publishing import get_draft_revision_label

    product_key: BuildKey | DraftKey | PublishKey
    product_label = products.publishing_name(product)
    match product_type:
        case "build":
            product_key = BuildKey(product=product_label, build=version_or_build)
        case "draft":
            if draft_revision_number is None:
                raise ValueError(
                    "For repeating builds of 'draft' type, need to provide draft revision number"
                )
            draft_revision = get_draft_revision_label(
                product=product_label,
                version=version_or_build,
                revision_num=draft_revision_number,
            )
            product_key = DraftKey(
                product=product_label,
                version=version_or_build,
                revision=draft_revision,
            )
        case "publish":
            product_key = PublishKey(product=product_label, version=version_or_build)
        case _:
            raise ValueError(
                f"Invalid product/build type supplied: '{version_or_build}'. Only options are 'build', 'draft', or 'publish'"
            )
    repeat_build(product_key, recipe_path), manual_version


if __name__ == "__main__":
    app()

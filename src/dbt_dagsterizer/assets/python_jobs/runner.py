"""Lazy resolution and invocation of python-job callables.

The callable is imported at **execution** time rather than at definition time so
that an import error surfaces as a failed run with a clear message instead of
breaking code-location loading for the whole project.  Because the importing
process is the one that runs the step, ``dbt_project/python`` is re-added to that
process's ``sys.path`` from the spec before the import is attempted.
"""
from __future__ import annotations

import importlib
import inspect
from collections.abc import Callable, Mapping
from typing import Any

import dagster as dg

from .auto_config import ensure_spec_python_dir_on_path

_POSITIONAL_KINDS = (
    inspect.Parameter.POSITIONAL_ONLY,
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
    inspect.Parameter.VAR_POSITIONAL,
)


def load_callable(dotted_path: str) -> Callable[..., Any]:
    """Import and return the callable named by a dotted path."""
    module_path, _, attribute = dotted_path.rpartition(".")
    if not module_path:
        raise RuntimeError(f"python job callable '{dotted_path}' must include a module path")

    try:
        module = importlib.import_module(module_path)
    except ImportError as exc:
        hint = (
            "Files under dbt_project/python/ are importable only when the python_jobs "
            "section is configured."
            if module_path.split(".")[0] != "dbt_project"
            else "Use a callable relative to dbt_project/python/, e.g. 'hello_world.write_hello'."
        )
        raise RuntimeError(
            f"Failed to import module '{module_path}' for python job callable '{dotted_path}': {exc}. "
            "The callable runs in the Dagster code-location process, so the module must be importable "
            "there: inside dbt_project/python/, inside the installed code-location package (e.g. "
            f"'my_package.python_jobs.hooks.notify'), or from a project dependency.  {hint}"
        ) from exc

    target = getattr(module, attribute, None)
    if target is None:
        raise RuntimeError(f"Module '{module_path}' has no attribute '{attribute}' (python job '{dotted_path}')")
    if not callable(target):
        raise RuntimeError(f"'{dotted_path}' resolved to a non-callable object of type {type(target).__name__}")
    return target


def _accepts_positional_argument(target: Callable[..., Any]) -> bool:
    """Whether the callable can bind one positional argument."""
    try:
        parameters = inspect.signature(target).parameters
    except (TypeError, ValueError):
        # Builtins and C-implemented callables often expose no signature; assume
        # they can take the context.
        return True
    return any(p.kind in _POSITIONAL_KINDS for p in parameters.values())


def run_python_job(*, context: Any, spec: Mapping[str, Any]) -> dg.MaterializeResult:
    """Execute a python-job callable and wrap its return value as asset metadata.

    Contract: the Dagster context is passed as the first positional argument when
    the callable declares a positional parameter, and the configured ``kwargs``
    are always passed as keyword arguments.  A mapping return value is merged
    into the materialization metadata.
    """
    ensure_spec_python_dir_on_path(spec)
    target = load_callable(spec["callable"])
    call_kwargs = dict(spec.get("kwargs") or {})
    args: tuple[Any, ...] = (context,) if _accepts_positional_argument(target) else ()
    result = target(*args, **call_kwargs)

    metadata: dict[str, Any] = {
        "callable": str(spec["callable"]),
        "upstream_dbt_model": str(spec["model"]),
    }
    if isinstance(result, Mapping):
        metadata.update({str(k): v for k, v in result.items()})
    elif result is not None:
        metadata["result"] = str(result)
    if call_kwargs:
        metadata["kwargs"] = dict(call_kwargs)

    context.log.info("Ran python job callable '%s'", spec["callable"])
    return dg.MaterializeResult(metadata=metadata)

"""Externalized HTML template loader for the JBOA-RSI dashboard."""

from pathlib import Path
from typing import Optional
import logging

_TEMPLATE_CACHE: dict[str, str] = {}


def get_templates_dir(base_dir: Optional[Path] = None) -> Path:
    """Resolve the directory holding externalized dashboard HTML templates.

    Checks the package directory first (standard uncompiled layout) and falls
    back to ``<base_dir>/lib/multistream/templates`` for Nuitka/PyInstaller
    compiled deployments.
    """
    candidates = [Path(__file__).resolve().parent]
    if base_dir is not None:
        try:
            candidates.append(
                Path(base_dir).resolve() / "lib" / "multistream" / "templates"
            )
        except Exception:
            pass
    try:
        candidates.append(Path.cwd() / "lib" / "multistream" / "templates")
    except Exception:
        pass

    for candidate in candidates:
        try:
            if candidate.is_dir():
                return candidate
        except OSError:
            continue
    return candidates[0]


def load_template(
    filename: str,
    *,
    base_dir: Optional[Path] = None,
    use_cache: bool = True,
) -> str:
    """Load an HTML template file as UTF-8 text.

    Raises ``FileNotFoundError`` with an actionable log message if the template
    file is missing so startup fails fast instead of serving an empty page.
    """
    safe_name = Path(filename).name
    if safe_name != filename or not safe_name:
        raise ValueError(f"Invalid template filename: {filename!r}")

    if use_cache and safe_name in _TEMPLATE_CACHE:
        return _TEMPLATE_CACHE[safe_name]

    search_dirs = [Path(__file__).resolve().parent]
    if base_dir is not None:
        try:
            bdir = Path(base_dir).resolve() / "lib" / "multistream" / "templates"
            if bdir not in search_dirs:
                search_dirs.append(bdir)
        except Exception:
            pass
    try:
        cwd_dir = Path.cwd() / "lib" / "multistream" / "templates"
        if cwd_dir not in search_dirs:
            search_dirs.append(cwd_dir)
    except Exception:
        pass

    for directory in search_dirs:
        candidate = directory / safe_name
        try:
            if candidate.is_file():
                content = candidate.read_text(encoding="utf-8")
                if use_cache:
                    _TEMPLATE_CACHE[safe_name] = content
                return content
        except OSError as exc:
            logging.error(
                "TEMPLATE_LOAD_ERROR file=%s path=%s err=%s",
                safe_name,
                candidate,
                exc,
            )
            raise

    searched = ", ".join(str(d / safe_name) for d in search_dirs)
    logging.error(
        "TEMPLATE_NOT_FOUND file=%s searched=[%s]", safe_name, searched
    )
    raise FileNotFoundError(
        f"Dashboard HTML template {safe_name!r} not found (searched: {searched})"
    )


def clear_template_cache() -> None:
    """Clear the in-memory template cache (useful for tests or hot reload)."""
    _TEMPLATE_CACHE.clear()

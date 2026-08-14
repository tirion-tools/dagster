"""Version checks for the standalone build.

Upstream this asserts `dagster_mssql.__version__ == dagster.__version__`, because in the
monorepo every package carries the same `1!0+dev` placeholder. A published build cannot:
it is versioned independently of the dagster it is pinned against, following dagster's own
library convention where 1.13.x core pairs with 0.29.x libraries.

The pairing assertions only mean anything against a released dagster, so they skip when
running in the monorepo against the dev placeholder.
"""

import warnings

import dagster
import pytest
from dagster_mssql.version import __version__
from packaging.version import Version

DEV_PLACEHOLDER = "1!0+dev"
released_dagster_only = pytest.mark.skipif(
    dagster.__version__ == DEV_PLACEHOLDER,
    reason="monorepo dagster carries the dev version placeholder",
)


def test_version_is_a_real_release_version():
    """The monorepo placeholder must not reach PyPI."""
    assert "dev" not in __version__
    assert Version(__version__) > Version("0")


@released_dagster_only
def test_version_tracks_the_pinned_dagster_minor():
    """Encodes which dagster this build was vendored against.

    dagster 1.13.x pairs with libraries at 0.29.x. Keeping them aligned is also what stops
    DagsterLibraryRegistry warning about a version mismatch on every import.
    """
    dagster_minor = Version(dagster.__version__).minor
    ours = Version(__version__)
    assert (ours.major, ours.minor) == (0, dagster_minor + 16), (
        f"dagster-mssql {__version__} does not pair with dagster {dagster.__version__};"
        " dagster 1.13.x expects libraries at 0.29.x"
    )


@released_dagster_only
def test_import_does_not_warn_about_versions():
    """A mismatch here is what produces the import-time UserWarning users would see."""
    import importlib

    import dagster_mssql

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        importlib.reload(dagster_mssql)


@released_dagster_only
def test_registry_is_registered_under_the_real_version():
    """The registry should hold the truth, not a value chosen to silence a check."""
    from dagster_shared.libraries import DagsterLibraryRegistry

    assert DagsterLibraryRegistry.get()["dagster-mssql"] == __version__


@released_dagster_only
def test_import_is_quiet_even_when_dagster_is_ahead():
    """Dagster patch releases move the version the registry expects.

    The package supports a range, so that comparison fires for a mismatch that is not
    real. It must not reach the user's logs.
    """
    import importlib

    import dagster_mssql

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        importlib.reload(dagster_mssql)

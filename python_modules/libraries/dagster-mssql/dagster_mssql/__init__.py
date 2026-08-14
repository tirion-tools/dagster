import warnings

from dagster_shared.libraries import DagsterLibraryRegistry

from dagster_mssql import _compat

# Must run before anything below imports dagster's storage internals: on a released
# dagster this is what adds the SQL Server column types, filtered indexes and config
# schema those modules expect. A no-op once the changes ship in dagster itself.
_compat.install()

from dagster_mssql.event_log import MSSQLEventLogStorage
from dagster_mssql.run_storage import MSSQLRunStorage
from dagster_mssql.schedule_storage import MSSQLScheduleStorage
from dagster_mssql.storage import DagsterMSSQLStorage
from dagster_mssql.version import __version__

# The real version is registered, and the one warning that registration can emit is
# dropped. That warning compares this package's version against the single one dagster
# expects, by exact string, so it fires for any dagster patch release later than the build
# -- once per process, in every daemon and code location, describing a mismatch that is not
# real. What this package actually supports is a range, stated by the dagster pin in
# pyproject.toml and checked properly by `_compat.verify_core_shape()`, which inspects the
# internals being patched rather than comparing version strings. Since a genuine
# incompatibility raises there at import, the string comparison adds nothing but noise.
with warnings.catch_warnings():
    warnings.filterwarnings("ignore", message=".*version mismatch.*", category=UserWarning)
    DagsterLibraryRegistry.register("dagster-mssql", __version__)

__all__ = [
    "DagsterMSSQLStorage",
    "MSSQLEventLogStorage",
    "MSSQLRunStorage",
    "MSSQLScheduleStorage",
    "__version__",
]

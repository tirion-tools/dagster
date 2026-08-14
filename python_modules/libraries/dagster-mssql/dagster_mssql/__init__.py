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

DagsterLibraryRegistry.register("dagster-mssql", __version__)
__all__ = ["DagsterMSSQLStorage", "MSSQLEventLogStorage", "MSSQLRunStorage", "MSSQLScheduleStorage"]

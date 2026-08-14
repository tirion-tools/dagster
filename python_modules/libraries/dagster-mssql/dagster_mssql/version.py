# Tracks dagster's own library versioning: dagster 1.13.x pairs with libraries at 0.29.x.
# Matching it states which dagster this build was vendored against, and keeps
# DagsterLibraryRegistry from warning about a version mismatch at import. A fix that does
# not follow a dagster release goes out as a .postN of the same version.
__version__ = "0.29.17"

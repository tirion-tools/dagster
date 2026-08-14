# Tracks dagster's own library versioning: dagster 1.13.x pairs with libraries at 0.29.x,
# so this states which dagster the build was vendored against. A fix that does not follow a
# dagster release goes out as a .postN of the same version.
#
# It will not match dagster's expected library version exactly for long: dagster patch
# releases move that expectation, and this package is pinned to a range rather than a
# single version. See `__init__.py` for what that means for the library registry.
__version__ = "0.29.17.post1"

"""
`sme` - the shared Python package for the UK SME Distress Early-Warning System.

The Databricks notebooks stay thin: they read and write tables, and call the
functions in this package to do the real work. Keeping the logic here means it
can be unit-tested on a laptop (pytest) and in GitHub Actions, without Databricks.
"""

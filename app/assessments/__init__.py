"""Service-side glue around the assessment packages.

The assessments themselves live in ``app.nutrient`` and ``app.gcn``. This
package holds the adapters that turn their results into domain models and the
pre-flight check that the reference tables an assessment reads are loaded.
"""

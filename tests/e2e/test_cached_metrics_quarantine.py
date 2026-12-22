import logging
from pathlib import Path

from tests.constants import TEST_CATALOG
from tests.e2e.conftest import run_notebook_job


logger = logging.getLogger(__name__)

# Caching (df.persist) only works on serverless environment version 5 and later
SERVERLESS_ENVIRONMENT_VERSION = "5"


def test_run_cached_metrics_quarantine_notebook(make_schema, make_notebook, make_job, library_ref):
    """Regression test: on serverless notebook jobs, summary metrics were silently not written when the checked data
    was cached for a quarantine save. The notebook runs that save with use_cached_result=True and checks the metrics.

    The job pins serverless environment version 5, where caching works. The notebook also checks that caching is
    effective before running the save, so the test cannot pass vacuously on an older environment.
    """
    schema = make_schema(catalog_name=TEST_CATALOG).name
    notebook_path = Path(__file__).parent / "notebooks" / "cached_metrics_quarantine_notebook.py"
    base_parameters = {
        "test_catalog": TEST_CATALOG,
        "test_schema": schema,
        "test_library_ref": library_ref,
    }
    run_notebook_job(
        notebook_path=notebook_path,
        make_notebook=make_notebook,
        make_job=make_job,
        library_reference=library_ref,
        task_key="cached_metrics_quarantine_notebook",
        base_parameters=base_parameters,
        environment_version=SERVERLESS_ENVIRONMENT_VERSION,
    )

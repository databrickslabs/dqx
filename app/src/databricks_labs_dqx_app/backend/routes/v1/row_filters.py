"""Row filter routes — check a rule's row filter against its table before it is saved.

- ``POST /row-filters/validate`` runs the filter through Spark analysis against the
  table (``SELECT 1 FROM <table> WHERE (<filter>) LIMIT 0``) on the configured SQL
  warehouse, as the caller (OBO). The editors call it as the author types, so a
  filter that would fail the run shows an inline error before Save or Submit.

Security: the filter must pass DQX's ``is_sql_query_safe`` (in the service), the
table name goes through ``validate_fqn`` + ``quote_fqn``, and no response or log
carries warehouse text, which can quote the filter's literals: only the Spark error
class, the task runner's hint for it, and a generic message.
"""

from typing import Annotated

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from fastapi import APIRouter, Depends, HTTPException

from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.dependencies import (
    get_app_settings_service,
    get_row_filter_validation_service,
    require_role,
)
from databricks_labs_dqx_app.backend.logger import logger
from databricks_labs_dqx_app.backend.models import RowFilterValidationIn, RowFilterValidationOut
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.compute_service import resolve_warehouse_id
from databricks_labs_dqx_app.backend.services.row_filter_validation_service import (
    RowFilterCheck,
    RowFilterValidationService,
)

# The roles that may edit a monitored table's applied rules (and so its row filters).
_AUTHORS_AND_ABOVE = [UserRole.ADMIN, UserRole.RULE_APPROVER, UserRole.RULE_AUTHOR]

router = APIRouter(dependencies=[require_role(*_AUTHORS_AND_ABOVE)])

_MESSAGES = {
    "valid": "The filter can be analysed against the table.",
    "invalid": "The filter could not be analysed against the table.",
    "unverified": "The filter could not be checked against the table.",
}


def _to_out(check: RowFilterCheck) -> RowFilterValidationOut:
    return RowFilterValidationOut(
        status=check.status,
        reason=check.reason,
        error_class=check.error_class,
        hint=check.hint,
        message=_MESSAGES[check.status],
    )


@router.post("/validate", response_model=RowFilterValidationOut, operation_id="validateRowFilter")
async def validate_row_filter(
    body: RowFilterValidationIn,
    svc: Annotated[RowFilterValidationService, Depends(get_row_filter_validation_service)],
    app_settings: Annotated[AppSettingsService, Depends(get_app_settings_service)],
) -> RowFilterValidationOut:
    """Check that Spark can analyse a row filter against the table it will run on."""
    if not resolve_warehouse_id(app_settings):
        raise HTTPException(status_code=503, detail="No SQL warehouse is configured. Set one in Configuration.")
    try:
        check = await svc.validate(
            table_fqn=body.table_fqn,
            row_filter=body.row_filter,
            column_mapping=body.column_mapping,
        )
    except UnsafeSqlQueryError:
        return RowFilterValidationOut(
            status="invalid",
            reason="unsafe_sql",
            message="The filter contains prohibited SQL and cannot be used.",
        )
    except ValueError:
        # validate_fqn's message echoes the name; a fixed message is enough here.
        raise HTTPException(status_code=400, detail="Invalid table name.")
    except Exception as e:
        # Never relay or log the exception text: warehouse messages can quote the filter's literals.
        logger.warning(f"Row filter check could not run ({type(e).__name__})")
        raise HTTPException(status_code=502, detail="Could not check the filter. Try again.") from e
    return _to_out(check)

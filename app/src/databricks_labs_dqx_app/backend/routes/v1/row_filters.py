"""Row filter routes — check a rule's row filter before it is saved.

- ``POST /row-filters/validate`` runs the filter through Spark analysis on the
  configured SQL warehouse, as the caller (OBO). With ``table_fqn`` it is analysed
  against that table (``SELECT 1 FROM <table> WHERE (<filter>) LIMIT 0``); the
  Apply Rules editor blocks Submit while it is invalid. With ``rule_id`` too, the
  filter is the one the application runs: its override, or the filter of the rule
  version it is pinned to (else the rule's current version), resolved as the
  materializer resolves it. Without a table it is a rule's
  default filter, analysed against a typed NULL column per declared slot; the
  slot families only approximate real column types, so the rule editor shows a
  failure as a warning and keeps Save enabled.

Security: the filter must pass DQX's ``is_sql_query_safe`` (in the service), the
table name goes through ``validate_fqn`` + ``quote_fqn`` and slot names through
``validate_identifier`` + backtick quoting, and no response or log
carries warehouse text, which can quote the filter's literals: only the Spark error
class, the task runner's hint for it, and a generic message.
"""

import asyncio
from typing import Annotated

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from fastapi import APIRouter, Depends, HTTPException

from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.dependencies import (
    get_app_settings_service,
    get_registry_service,
    get_row_filter_validation_service,
    require_role,
)
from databricks_labs_dqx_app.backend.logger import logger
from databricks_labs_dqx_app.backend.models import RowFilterValidationIn, RowFilterValidationOut
from databricks_labs_dqx_app.backend.registry_models import RuleDefinition
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.compute_service import resolve_warehouse_id
from databricks_labs_dqx_app.backend.services.materializer import applied_version_number
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService
from databricks_labs_dqx_app.backend.services.row_filter_validation_service import (
    FilterSlot,
    RowFilterCheck,
    RowFilterValidationService,
    applied_rule_probes,
)

# The roles that may edit a monitored table's applied rules (and so its row filters).
_AUTHORS_AND_ABOVE = [UserRole.ADMIN, UserRole.RULE_APPROVER, UserRole.RULE_AUTHOR]

router = APIRouter(dependencies=[require_role(*_AUTHORS_AND_ABOVE)])

_MESSAGES = {
    "valid": "Spark could analyse the filter.",
    "invalid": "Spark could not analyse the filter.",
    "unverified": "The filter could not be checked.",
}


def _to_out(check: RowFilterCheck) -> RowFilterValidationOut:
    return RowFilterValidationOut(
        status=check.status,
        reason=check.reason,
        error_class=check.error_class,
        hint=check.hint,
        message=(
            "The rule runs with no filter to check." if check.reason == "not_applicable" else _MESSAGES[check.status]
        ),
    )


def _applied_rule_definition(registry: RegistryService, rule_id: str, pinned_version: int | None) -> RuleDefinition:
    """The definition of the rule version an application runs, resolved as the materializer does.

    Raises:
        HTTPException: 404 when the rule or that version doesn't exist, so nothing would run.
    """
    rule = registry.get_rule(rule_id)
    version_number = applied_version_number(pinned_version, rule)
    version = registry.get_version(rule_id, version_number) if rule and version_number > 0 else None
    if version is None:
        raise HTTPException(status_code=404, detail="The rule version this application runs was not found.")
    return version.definition


@router.post("/validate", response_model=RowFilterValidationOut, operation_id="validateRowFilter")
async def validate_row_filter(
    body: RowFilterValidationIn,
    svc: Annotated[RowFilterValidationService, Depends(get_row_filter_validation_service)],
    app_settings: Annotated[AppSettingsService, Depends(get_app_settings_service)],
    registry: Annotated[RegistryService, Depends(get_registry_service)],
) -> RowFilterValidationOut:
    """Check that Spark can analyse a row filter against the table it will run on."""
    # The request model guarantees table_fqn and rule_id together, and a filter without them.
    definition: RuleDefinition | None = None
    if body.rule_id is not None:
        definition = await asyncio.to_thread(_applied_rule_definition, registry, body.rule_id, body.pinned_version)
        # A rule that runs with no filter needs no warehouse, so it is never left waiting on one.
        if not applied_rule_probes(definition, body.row_filter, body.column_mappings)[1]:
            return _to_out(RowFilterCheck(status="valid", reason="not_applicable"))
    if not resolve_warehouse_id(app_settings):
        raise HTTPException(status_code=503, detail="No SQL warehouse is configured. Set one in Configuration.")
    try:
        if definition is not None and body.table_fqn is not None:
            check = await svc.validate_applied_rule(
                table_fqn=body.table_fqn,
                definition=definition,
                row_filter=body.row_filter,
                column_mappings=body.column_mappings,
            )
        else:
            check = await svc.validate_rule_filter(
                row_filter=body.row_filter or "",
                slots=[FilterSlot(name=s.name, family=s.family) for s in body.slots],
            )
    except UnsafeSqlQueryError:
        return RowFilterValidationOut(
            status="invalid",
            reason="unsafe_sql",
            message="The filter contains prohibited SQL and cannot be used.",
        )
    except ValueError:
        # The validators' messages echo the name; a fixed message is enough here.
        raise HTTPException(status_code=400, detail="Invalid table, slot or column name.")
    except Exception as e:
        # Never relay or log the exception text: warehouse messages can quote the filter's literals.
        logger.warning(f"Row filter check could not run ({type(e).__name__})")
        raise HTTPException(status_code=502, detail="Could not check the filter. Try again.") from e
    return _to_out(check)

"""Data Products (Table Spaces) routes (Data Products Task 4; lifecycle P21 item 30).

CRUD + submit/approve/reject review lifecycle + member management + run
fan-out over
:class:`~databricks_labs_dqx_app.backend.services.data_product_service.DataProductService`.
RBAC (design spec §5): view VIEWER+; create/update/delete/members/submit
RULE_AUTHOR+; approve/reject approvers-only (same gate as the monitored-table
approve/reject routes); run is gated on CAN_RUN_ROLES (ADMIN + RULE_AUTHOR).
"""

from collections.abc import Callable
from typing import Annotated, Any

from databricks.sdk import WorkspaceClient
from fastapi import APIRouter, Depends, HTTPException, Query

from databricks_labs_dqx_app.backend import _scheduler_registry as scheduler_registry
from databricks_labs_dqx_app.backend.common.approvals import ApprovalMode, mark_auto_approver, should_auto_approve
from databricks_labs_dqx_app.backend.common.authorization import CAN_RUN_ROLES, UserRole
from databricks_labs_dqx_app.backend.common.permissions import ObjectType, Privilege
from databricks_labs_dqx_app.backend.dependencies import (
    get_lifecycle_history_reader,
    get_lifecycle_history_service,
    CurrentPrincipalIds,
    CurrentUserRole,
    get_app_settings_service,
    get_data_product_service,
    get_draft_run_gate_service,
    get_obo_ws,
    get_permissions_service,
    get_schedule_grant_service,
    get_scheduler_wake_marker,
    require_role,
)
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.binding_run_service import IncrementalNotAllowedError
from databricks_labs_dqx_app.backend.services.draft_run_gate_service import (
    DraftRunGateService,
    DraftRunRequiredError,
)
from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService
from databricks_labs_dqx_app.backend.logger import logger
from databricks_labs_dqx_app.backend.services.scheduler_wake import SchedulerWakeMarker
from databricks_labs_dqx_app.backend.models import (
    AddDataProductMemberIn,
    CollectionChangeOut,
    CreateDataProductIn,
    DataProductChangesOut,
    DataProductOut,
    DataProductVersionOut,
    HistoryEventOut,
    LifecycleRationaleIn,
    RunDataProductIn,
    SaveDataProductIn,
    RunDataProductOut,
    UpdateDataProductIn,
)
from databricks_labs_dqx_app.backend.services.schedule_grant_service import (
    CannotManageError,
    WarehouseUnavailableError,
    inspection_failure_detail,
    ScheduleGrantService,
    manage_block_detail,
)
from databricks_labs_dqx_app.backend.services.lifecycle_history import LifecycleHistoryService
from databricks_labs_dqx_app.backend.services.data_product_service import (
    compare_collection_states,
    BindingNotApprovedError,
    DataProductService,
    DuplicateDataProductNameError,
    InvalidStatusTransitionError,
    NoRunnableMembersError,
)

router = APIRouter()

_VIEWERS_PLUS = [UserRole.ADMIN, UserRole.RULE_APPROVER, UserRole.RULE_AUTHOR, UserRole.VIEWER]
_AUTHORS_AND_ABOVE = [UserRole.ADMIN, UserRole.RULE_APPROVER, UserRole.RULE_AUTHOR]
_APPROVERS_ONLY = [UserRole.ADMIN, UserRole.RULE_APPROVER]


def _current_user_email(obo_ws: WorkspaceClient) -> str:
    user = obo_ws.current_user.me()
    return user.user_name or "unknown"


# ------------------------------------------------------------------
# List / Get
# ------------------------------------------------------------------


@router.get(
    "",
    response_model=list[DataProductOut],
    operation_id="listDataProducts",
    dependencies=[require_role(*_VIEWERS_PLUS)],
)
def list_data_products(
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    wake: Annotated[SchedulerWakeMarker, Depends(get_scheduler_wake_marker)],
) -> list[DataProductOut]:
    """List every data product with resolved members and list-view counters.

    Signals the scheduler on the way in (the Collections page load), so a
    run started with no page watching gets its score refreshed promptly.
    """
    wake.signal()
    try:
        return [DataProductOut.from_domain(d) for d in svc.list_products()]
    except Exception as e:
        logger.error(f"Failed to list data products: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to list data products: {e}")


@router.get(
    "/{product_id}",
    response_model=DataProductOut,
    operation_id="getDataProduct",
    dependencies=[require_role(*_VIEWERS_PLUS)],
)
def get_data_product(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
) -> DataProductOut:
    """Get a single data product with its resolved members."""
    try:
        detail = svc.get(product_id)
        if detail is None:
            raise HTTPException(status_code=404, detail=f"Data product not found: {product_id}")
        return DataProductOut.from_domain(detail)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to get data product: {e}")


@router.get(
    "/{product_id}/changes",
    response_model=DataProductChangesOut,
    operation_id="getDataProductChanges",
    dependencies=[require_role(*_VIEWERS_PLUS)],
)
def get_data_product_changes(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_reader)],
    base: Annotated[int | None, Query(ge=0, description="Base version (0 = nothing approved)")] = None,
    target: Annotated[int | None, Query(ge=1, description="Target version; omit for the current members")] = None,
    base_step: Annotated[
        int | None, Query(ge=1, description="History step on the base side, instead of a version")
    ] = None,
    target_step: Annotated[
        int | None, Query(ge=1, description="History step on the target side, instead of a version")
    ] = None,
) -> DataProductChangesOut:
    """Compare a collection between two sides: its settings, then each member (added / removed / modified / unchanged).

    A side is an approved version, a history step (the state a saved draft or
    other step left), or for the target the current members. With no *base*
    or *target*: a collection with changes not yet approved compares its
    approved version with its current members; otherwise its latest version
    with the one before it.
    """
    if (base is not None and base_step is not None) or (target is not None and target_step is not None):
        raise HTTPException(status_code=400, detail="Give a version or a history step for each side, not both")
    steps = base_step is not None or target_step is not None
    try:
        result = svc.changes(product_id, None if steps else base, None if steps else target)
        if steps:
            if target is not None and target > result.approved_version:
                raise ValueError(f"Version {target} doesn't exist (latest is {result.approved_version})")
            states = {v.version: v.state for v in result.versions}
            before = (
                _step_state(history, product_id, base_step)
                if base_step is not None
                else (states.get(base) if base else None)
            )
            if target_step is not None:
                after = _step_state(history, product_id, target_step)
            elif target is not None:
                after = states.get(target)
            else:
                after = svc.current_state(product_id)
            result.changes = compare_collection_states(before, after)
            result.base_version = base or 0
            result.target_version = target
            # A version side approved before collections recorded their versions can't be shown.
            result.base_recorded = all(not v or v in states for v in (base, target))
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to compare data product {product_id} changes: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to compare data product changes: {e}")
    counts = {status: 0 for status in ("added", "removed", "modified", "unchanged")}
    for change in result.changes:
        counts[change.status] += 1
    return DataProductChangesOut(
        product_id=product_id,
        approved_version=result.approved_version,
        has_pending_changes=result.has_pending_changes,
        base_version=result.base_version,
        target_version=result.target_version,
        base_step=base_step,
        target_step=target_step,
        base_recorded=result.base_recorded,
        counts=counts,
        versions=[
            DataProductVersionOut(version=v.version, created_by=v.created_by, created_at=v.created_at)
            for v in result.versions
        ],
        changes=[
            CollectionChangeOut(key=c.key, name=c.name, status=c.status, before=c.before, after=c.after)
            for c in result.changes
        ],
    )


@router.get(
    "/{product_id}/history",
    response_model=list[HistoryEventOut],
    operation_id="listDataProductHistory",
    dependencies=[require_role(*_VIEWERS_PLUS)],
)
def list_data_product_history(
    product_id: str,
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_reader)],
) -> list[HistoryEventOut]:
    """A collection's history, newest first: created, edits, and each submit, approve, reject and withdraw."""
    try:
        events = history.list_events("data_product", product_id)
    except Exception as e:
        logger.error(f"Failed to list review events for data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to list review events: {e}")
    return [HistoryEventOut(**vars(e)) for e in events]


def _step_state(history: LifecycleHistoryService, product_id: str, history_id: int) -> dict[str, Any] | None:
    """The state a history step of the collection left, or None if it recorded none.

    Raises:
        LookupError: *history_id* isn't one of the collection's steps (HTTP 404).
    """
    found, snapshot = history.get_snapshot("data_product", product_id, history_id)
    if not found:
        raise LookupError(f"History step not found: {history_id}")
    return snapshot if isinstance(snapshot, dict) else None


# ------------------------------------------------------------------
# Create / Update / Delete
# ------------------------------------------------------------------


@router.post(
    "",
    response_model=DataProductOut,
    operation_id="createDataProduct",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def create_data_product(
    body: CreateDataProductIn,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
) -> DataProductOut:
    """Create a new data product (status ``draft``, no approver gate)."""
    try:
        user_email = _current_user_email(obo_ws)
        product = svc.create(
            body.name,
            body.description,
            body.owner,
            user_email,
            owner_display_name=body.owner_display_name,
        )
        history.record(
            "data_product",
            product.product_id,
            "create",
            user_email,
            new_status=product.status,
            details={"name": product.name},
        )
        detail = svc.get(product.product_id)
        assert detail is not None  # just created
        return DataProductOut.from_domain(detail)
    except DuplicateDataProductNameError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to create data product: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to create data product: {e}")


@router.patch(
    "/{product_id}",
    response_model=DataProductOut,
    operation_id="updateDataProduct",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def update_data_product(
    product_id: str,
    body: UpdateDataProductIn,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
    grant_svc: Annotated[ScheduleGrantService, Depends(get_schedule_grant_service)],
) -> DataProductOut:
    """Apply a partial update. A definition edit flips the space back to ``draft``;
    a schedule-only update keeps its current status (see ``DataProductService.update``).

    Requires ``MODIFY`` on the table space (direct/inherited/owner) unless the
    caller is an admin/approver.

    When a schedule is being *set* (a non-empty cron), the caller must be able to
    grant the scheduler service principals SELECT on *every* member table —
    scheduled runs have no OBO token and read as those SPs. If the caller can
    grant on all members we do so (idempotently) before saving; if they lack
    MANAGE on any member the save is hard-blocked (403) naming the blocked
    tables and, for each, the users/groups that hold MANAGE (Task 12).
    """
    user_email = _current_user_email(obo_ws)
    perms.require_object(
        ObjectType.DATA_PRODUCT.value,
        product_id,
        Privilege.MODIFY,
        role=role,
        principal_ids=set(principal_ids),
        principal_email=user_email,
    )
    updates = body.model_dump(exclude_unset=True)

    _require_schedule_grants(product_id, updates, lambda: svc.member_table_fqns(product_id), grant_svc)

    try:
        updated = svc.update(product_id, updates, user_email)
        history.record(
            "data_product",
            product_id,
            "update",
            user_email,
            new_status=updated.status,
            details={"fields": sorted(updates)},
        )
        detail = svc.get(product_id)
        assert detail is not None  # just updated
        return DataProductOut.from_domain(detail)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except DuplicateDataProductNameError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to update data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to update data product: {e}")


def _require_schedule_grants(
    product_id: str,
    updates: dict[str, object],
    member_fqns_of: Callable[[], list[str]],
    grant_svc: ScheduleGrantService,
) -> None:
    """When *updates* set a schedule, grant the scheduler read access to every member table, or refuse.

    Scheduled runs have no OBO token and read as the scheduler service
    principals, so the caller must be able to grant them SELECT on each member
    (403 naming the tables they can't, with who can; 503 when it can't be checked).
    *member_fqns_of* gives the member tables the schedule will read, only read
    when a schedule is being set.
    """
    if not (str(updates.get("schedule_cron") or "")).strip():
        return
    member_fqns = member_fqns_of()
    # Resolve the caller identity once so the per-table MANAGE gate below
    # reads it from cache instead of re-issuing current_user.me() each time.
    grant_svc.prime_caller_identity()
    grant_svc.prime_read_probes(member_fqns)
    blocked: list[tuple[str, list[dict[str, str]]]] = []
    try:
        for fqn in member_fqns:
            if not grant_svc.can_schedule(fqn):
                blocked.append((fqn, grant_svc.manage_holders(fqn)))
    except WarehouseUnavailableError as e:
        logger.warning("Collection schedule gate inconclusive for %s: %s", product_id, e)
        raise HTTPException(status_code=503, detail=inspection_failure_detail(e))
    if blocked:
        raise HTTPException(status_code=403, detail=manage_block_detail(blocked))
    try:
        # Every member passed can_schedule above, so grant with the precleared
        # call — grant_select_to_schedulers would re-run the same ownership +
        # effective-privilege round-trips, doubling the UC calls per table.
        grant_svc.prime_scheduler_sp_identities()
        for fqn in member_fqns:
            grant_svc.grant_select_precleared(fqn)
    except CannotManageError as e:
        raise HTTPException(status_code=403, detail=manage_block_detail([(e.fqn, e.manage_holders)]))
    except Exception as e:
        logger.error(f"Failed to grant scheduler access for product {product_id}: {e}", exc_info=True)
        raise HTTPException(
            status_code=502,
            detail="Could not grant the scheduler read access to the collection's tables.",
        )


@router.delete(
    "/{product_id}",
    operation_id="deleteDataProduct",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def delete_data_product(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
) -> dict[str, str]:
    """Delete a data product and its members.

    Requires ``MODIFY`` on the table space unless the caller is an admin/approver.
    """
    perms.require_object(
        ObjectType.DATA_PRODUCT.value,
        product_id,
        Privilege.MODIFY,
        role=role,
        principal_ids=set(principal_ids),
        principal_email=_current_user_email(obo_ws),
    )
    try:
        svc.delete(product_id)
        history.record("data_product", product_id, "delete", _current_user_email(obo_ws))
        return {"status": "deleted", "product_id": product_id}
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to delete data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to delete data product: {e}")


# ------------------------------------------------------------------
# Members
# ------------------------------------------------------------------


@router.post(
    "/{product_id}/members",
    response_model=DataProductOut,
    operation_id="addDataProductMember",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def add_data_product_member(
    product_id: str,
    body: AddDataProductMemberIn,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
) -> DataProductOut:
    """Add (or update the pin of) a member. Upserts by ``binding_id``.

    Adding a table to a space mutates the space, so it requires ``APPLY`` on
    the table space (in the day-one baseline; tightenable via a grant) unless
    the caller is an admin/approver.

    400 if the binding is not approved (P3.2 — draft tables cannot join
    table spaces); 404 if the product or binding does not exist.
    """
    user_email = _current_user_email(obo_ws)
    perms.require_object(
        ObjectType.DATA_PRODUCT.value,
        product_id,
        Privilege.APPLY,
        role=role,
        principal_ids=set(principal_ids),
        principal_email=user_email,
    )
    try:
        svc.add_member(product_id, body.binding_id, body.pinned_version, user_email)
        history.record(
            "data_product",
            product_id,
            "update",
            user_email,
            new_status="draft",
            details={"member": body.binding_id, "pinned_version": body.pinned_version},
        )
        detail = svc.get(product_id)
        assert detail is not None  # just added a member to it
        return DataProductOut.from_domain(detail)
    except (LookupError, RuntimeError) as e:
        raise HTTPException(status_code=404, detail=str(e))
    except BindingNotApprovedError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to add member to data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to add data product member: {e}")


@router.delete(
    "/{product_id}/members/{member_id}",
    response_model=DataProductOut,
    operation_id="removeDataProductMember",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def remove_data_product_member(
    product_id: str,
    member_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
) -> DataProductOut:
    """Remove a member from a data product.

    Requires ``APPLY`` on the table space unless the caller is an admin/approver.
    """
    user_email = _current_user_email(obo_ws)
    perms.require_object(
        ObjectType.DATA_PRODUCT.value,
        product_id,
        Privilege.APPLY,
        role=role,
        principal_ids=set(principal_ids),
        principal_email=user_email,
    )
    try:
        svc.remove_member(product_id, member_id, user_email)
        history.record(
            "data_product",
            product_id,
            "update",
            user_email,
            new_status="draft",
            details={"removed_member": member_id},
        )
        detail = svc.get(product_id)
        assert detail is not None  # just removed a member from it
        return DataProductOut.from_domain(detail)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to remove member {member_id} from data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to remove data product member: {e}")


@router.post(
    "/{product_id}/save",
    response_model=DataProductOut,
    operation_id="saveDataProduct",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def save_data_product(
    product_id: str,
    body: SaveDataProductIn,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
    grant_svc: Annotated[ScheduleGrantService, Depends(get_schedule_grant_service)],
) -> DataProductOut:
    """Save the collection's page in one request: its changed settings, then its tables and pins.

    The same as ``updateDataProduct`` followed by adding, re-pinning and
    removing members (with the same permissions: ``MODIFY`` for settings,
    ``APPLY`` for members, and the schedule grant gate), recorded as one edit
    in the collection's history.
    """
    user_email = _current_user_email(obo_ws)
    updates = body.updates.model_dump(exclude_unset=True) if body.updates else {}
    detail = svc.get(product_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Data product not found: {product_id}")
    current = {m.binding_id: m for m in detail.members}
    desired = {m.binding_id: m.pinned_version for m in body.members} if body.members is not None else None
    added = [b for b in desired if b not in current] if desired is not None else []
    repinned = (
        [b for b, pin in desired.items() if b in current and current[b].pinned_version != pin]
        if desired is not None
        else []
    )
    removed = [m for b, m in current.items() if b not in desired] if desired is not None else []
    for privilege, needed in ((Privilege.MODIFY, bool(updates)), (Privilege.APPLY, bool(added or repinned or removed))):
        if needed:
            perms.require_object(
                ObjectType.DATA_PRODUCT.value,
                product_id,
                privilege,
                role=role,
                principal_ids=set(principal_ids),
                principal_email=user_email,
            )
    if not (updates or added or repinned or removed):
        return DataProductOut.from_domain(detail)
    # The schedule reads the members after this save, so the scheduler is granted on those.
    after = list(desired) if desired is not None else list(current)
    _require_schedule_grants(product_id, updates, lambda: svc.table_fqns_of(after), grant_svc)
    try:
        with svc.transaction():
            # Check new members in the same transaction as the writes. Re-pins
            # keep add_member's existing semantics: an existing member is not
            # retroactively evicted when its binding later leaves approved.
            svc.require_approved_bindings(added)
            status = detail.product.status
            if updates:
                status = svc.update(product_id, updates, user_email).status
            for binding_id in [*added, *repinned]:
                svc.add_member(product_id, binding_id, desired[binding_id] if desired else None, user_email)
                status = "draft"
            for member in removed:
                svc.remove_member(product_id, member.id, user_email)
                status = "draft"
        # History stays best-effort: a failed audit insert must not abort the
        # already-committed domain transaction (Postgres aborts on any SQL error).
        history.record(
            "data_product",
            product_id,
            "update",
            user_email,
            new_status=status,
            details={
                "fields": sorted(updates),
                "members_added": added,
                "members_repinned": repinned,
                "members_removed": [m.binding_id for m in removed],
            },
        )
        saved = svc.get(product_id)
        assert saved is not None  # just saved
        return DataProductOut.from_domain(saved)
    except (LookupError, RuntimeError) as e:
        raise HTTPException(status_code=404, detail=str(e))
    except BindingNotApprovedError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except DuplicateDataProductNameError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to save data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to save the collection")


# ------------------------------------------------------------------
# Review lifecycle (submit / approve / reject) — P21 item 30
#
# A Table Space carries the SAME review lifecycle as registry rules and
# monitored tables (draft -> pending_approval -> approved/rejected). Submit
# is RULE_AUTHOR+ (authors submit their own work); approve/reject are
# approvers-only — same gate as the monitored-table approve/reject routes.
# ------------------------------------------------------------------


@router.post(
    "/{product_id}/submit",
    response_model=DataProductOut,
    operation_id="submitDataProduct",
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def submit_data_product(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    app_settings: Annotated[AppSettingsService, Depends(get_app_settings_service)],
    draft_run_gate: Annotated[DraftRunGateService, Depends(get_draft_run_gate_service)],
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    body: LifecycleRationaleIn | None = None,
) -> DataProductOut:
    """Submit a Table Space for review — moves ``draft``/``rejected`` -> ``pending_approval``.

    409 if the space is already ``approved`` with no changes since publish
    (:meth:`DataProductService.submit`).

    Honours the app-wide approvals mode (issue #94): in ``disabled`` mode, or in
    ``auto_bypass`` mode when the caller can edit AND approve the space
    (:meth:`PermissionsService.can_edit_and_approve`), the space is approved in
    the same call (bumping its version) with the caller recorded as the approver
    carrying an ``(auto)`` marker.
    """
    rationale = body.rationale if body else None
    try:
        user_email = _current_user_email(obo_ws)
        # Require-draft-run gate (issue B2-12): when the admin setting is on, the
        # space cannot enter review (nor take the auto-approve shortcut) until a
        # draft run has been recorded for at least one member table. Checked
        # BEFORE the submit transition so it blocks both paths. 409 when
        # unsatisfied; a space with no members is vacuously allowed.
        gate_detail = svc.get(product_id)
        if gate_detail is None:
            raise HTTPException(status_code=404, detail=f"Table space not found: {product_id}")
        draft_run_gate.enforce(
            enabled=app_settings.get_require_draft_run_before_submit(),
            table_fqns=[m.table_fqn for m in gate_detail.members],
            # B2-118: the product's ``updated_at`` is bumped on every membership
            # / config edit (each flips the space back to ``draft``), so a member
            # run must be newer than the last edit to count as a fresh test.
            last_change_time=gate_detail.product.updated_at,
        )
        svc.submit(product_id, user_email, rationale=rationale)
        # A re-submit of a collection already in review only counts when it adds a note.
        if gate_detail.product.status != "pending_approval" or rationale:
            history.record(
                "data_product",
                product_id,
                "submit",
                user_email,
                prev_status=gate_detail.product.status,
                new_status="pending_approval",
                rationale=rationale,
            )
        # Only the auto-approving modes (``disabled`` / ``auto_bypass``) consult
        # the object-aware predicate; ``enabled`` never auto-approves, so skip
        # its permission + owner lookups entirely.
        mode = app_settings.get_approvals_mode()
        can_edit_and_approve = mode != ApprovalMode.ENABLED and perms.can_edit_and_approve(
            ObjectType.DATA_PRODUCT.value,
            product_id,
            role=role,
            principal_ids=set(principal_ids),
            owner_email=perms.get_object_owner(ObjectType.DATA_PRODUCT.value, product_id),
            principal_email=user_email,
        )
        if should_auto_approve(mode, can_edit_and_approve=can_edit_and_approve):
            approved = svc.approve(product_id, mark_auto_approver(user_email), rationale=rationale)
            history.record(
                "data_product",
                product_id,
                "approve",
                mark_auto_approver(user_email),
                prev_status="pending_approval",
                new_status="approved",
                version=approved.version,
                rationale=rationale,
            )
            # Auto-approve activates any cron on the space — wake the scheduler.
            scheduler_registry.notify_scheduler()
        detail = svc.get(product_id)
        assert detail is not None  # just submitted it
        return DataProductOut.from_domain(detail)
    except HTTPException:
        raise
    except DraftRunRequiredError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except InvalidStatusTransitionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to submit data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to submit data product: {e}")


@router.post(
    "/{product_id}/approve",
    response_model=DataProductOut,
    operation_id="approveDataProduct",
    dependencies=[require_role(*_APPROVERS_ONLY)],
)
def approve_data_product(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    body: LifecycleRationaleIn | None = None,
) -> DataProductOut:
    """Approve a Table Space — bumps ``version`` by 1 and sets ``status='approved'``.

    409 if the space is not ``pending_approval`` (the 557a486 lesson).
    """
    try:
        user_email = _current_user_email(obo_ws)
        rationale = body.rationale if body else None
        with svc.transaction():
            approved = svc.approve(product_id, user_email, rationale=rationale)
        # As elsewhere, a best-effort history failure cannot roll back approval.
        history.record(
            "data_product",
            product_id,
            "approve",
            user_email,
            prev_status="pending_approval",
            new_status="approved",
            version=approved.version,
            rationale=rationale,
        )
        # Approval activates any cron on the space — wake the scheduler so its
        # first run does not wait out the idle poll interval.
        scheduler_registry.notify_scheduler()
        detail = svc.get(product_id)
        assert detail is not None  # just approved it
        return DataProductOut.from_domain(detail)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except InvalidStatusTransitionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to approve data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to approve data product: {e}")


@router.post(
    "/{product_id}/reject",
    response_model=DataProductOut,
    operation_id="rejectDataProduct",
    dependencies=[require_role(*_APPROVERS_ONLY)],
)
def reject_data_product(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
    body: LifecycleRationaleIn | None = None,
) -> DataProductOut:
    """Reject a Table Space — sets ``status='rejected'``.

    409 if the space is not ``pending_approval``.
    """
    try:
        user_email = _current_user_email(obo_ws)
        rationale = body.rationale if body else None
        svc.reject(product_id, user_email, rationale=rationale)
        history.record(
            "data_product",
            product_id,
            "reject",
            user_email,
            prev_status="pending_approval",
            new_status="rejected",
            rationale=rationale,
        )
        detail = svc.get(product_id)
        assert detail is not None  # just rejected it
        return DataProductOut.from_domain(detail)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except InvalidStatusTransitionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to reject data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to reject data product: {e}")


@router.post(
    "/{product_id}/revert",
    response_model=DataProductOut,
    operation_id="revertDataProduct",
    # Submit's counterpart — gated to authors-and-above, not approvers-only.
    dependencies=[require_role(*_AUTHORS_AND_ABOVE)],
)
def revert_data_product(
    product_id: str,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    history: Annotated[LifecycleHistoryService, Depends(get_lifecycle_history_service)],
) -> DataProductOut:
    """Withdraw a pending submission — ``pending_approval`` -> ``draft``.

    Lets an author pull their own space back to keep editing before an approver
    acts. 409 if the space is not ``pending_approval``.
    """
    try:
        user_email = _current_user_email(obo_ws)
        svc.revert(product_id, user_email)
        history.record(
            "data_product", product_id, "withdraw", user_email, prev_status="pending_approval", new_status="draft"
        )
        detail = svc.get(product_id)
        assert detail is not None  # just reverted it
        return DataProductOut.from_domain(detail)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except InvalidStatusTransitionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to revert data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to revert data product: {e}")


# ------------------------------------------------------------------
# Run
# ------------------------------------------------------------------


@router.post(
    "/{product_id}/run",
    response_model=RunDataProductOut,
    operation_id="runDataProduct",
    # Run gate: only ADMIN and RULE_AUTHOR may trigger runs.
    dependencies=[require_role(*CAN_RUN_ROLES)],
)
def run_data_product(
    product_id: str,
    body: RunDataProductIn,
    svc: Annotated[DataProductService, Depends(get_data_product_service)],
    obo_ws: Annotated[WorkspaceClient, Depends(get_obo_ws)],
    role: CurrentUserRole,
    principal_ids: CurrentPrincipalIds,
    perms: Annotated[PermissionsService, Depends(get_permissions_service)],
    wake: Annotated[SchedulerWakeMarker, Depends(get_scheduler_wake_marker)],
) -> RunDataProductOut:
    """Run every runnable member of a data product through a shared run set.

    Requires ``EXECUTE`` on the data product (direct/inherited/owner)
    unless the caller is an admin/approver.
    """
    user_email = _current_user_email(obo_ws)
    perms.require_object(
        ObjectType.DATA_PRODUCT.value,
        product_id,
        Privilege.EXECUTE,
        role=role,
        principal_ids=set(principal_ids),
        principal_email=user_email,
    )
    try:
        result = svc.run(
            product_id,
            source=body.source,
            user_email=user_email,
            trigger="manual",
            sample_size=body.sample_size,
            scan_mode=body.scan_mode,
        )
        wake.signal()
        return RunDataProductOut.from_domain(result)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except IncrementalNotAllowedError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except NoRunnableMembersError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to run data product {product_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to run data product: {e}")

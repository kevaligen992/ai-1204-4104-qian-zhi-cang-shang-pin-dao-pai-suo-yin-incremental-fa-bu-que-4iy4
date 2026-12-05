"""Inventory-vs-segment reconciliation algorithm, protective takedown adjudication, and signing."""

from __future__ import annotations

from typing import Any

from fresh_index_ledger.core.epoch_db import (
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
)

from .contracts import DepotInventoryTruth, ProtectiveTakedownVerdict, ReconciliationReceipt, SkuDiscrepancy

PHANTOM_SELLABLE_KIND = "PHANTOM_SELLABLE"
PROTECTIVE_REASON = "reconcile_phantom_sellable"

DEFAULT_DEVIATION_POLICY: dict[str, Any] = {
    "max_phantom_sellable_count": 2,
    "max_phantom_sellable_ratio": 0.10,
    "ratio_min_indexed_visible": 20,
    "max_phantom_exposure_units": 25,
    "wms_staleness_minutes": 30,
    "auto_protective_takedown": True,
    "stale_wms_blocks_auto_takedown": True,
}


def _window_active_at(doc: dict[str, Any], as_of_ts: str) -> bool:
    instant = parse_iso_utc(as_of_ts)
    start_dt = parse_iso_utc(str(doc["effective_start_ts"]))
    end_dt = parse_iso_utc(str(doc["effective_end_ts"]))
    return start_dt <= instant < end_dt


def compute_visible_indexed_skus(
    segment_payload: dict[str, Any],
    revoked_skus: frozenset[str],
    as_of_ts: str,
) -> dict[str, dict[str, Any]]:
    """Extract the exact set of SKUs currently searchable at as_of_ts after tombstones and windows."""
    documents: dict[str, dict[str, Any]] = segment_payload.get("documents", {})
    visible: dict[str, dict[str, Any]] = {}
    for sku_id, doc in documents.items():
        if sku_id in revoked_skus:
            continue
        if int(doc.get("stock_qty", 0)) <= 0:
            continue
        if not _window_active_at(doc, as_of_ts):
            continue
        visible[sku_id] = doc
    return visible


def sign_reconciliation_body(
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    fingerprint: str,
    as_of_ts: str,
    indexed_visible_count: int,
    physical_sellable_count: int,
    revoked_count: int,
    status: str,
    discrepancies: tuple[SkuDiscrepancy, ...],
    protective_action: ProtectiveTakedownVerdict | None = None,
) -> str:
    """Generate deterministic SHA-256 signature binding receipt counts, fingerprint, diffs, and verdict."""
    body = {
        "depot_id": depot_id,
        "epoch_id": epoch_id,
        "segment_id": segment_id,
        "fingerprint": fingerprint,
        "as_of_ts": as_of_ts,
        "indexed_visible_count": indexed_visible_count,
        "physical_sellable_count": physical_sellable_count,
        "revoked_count": revoked_count,
        "status": status,
        "discrepancies": [d.to_dict() for d in discrepancies],
        "protective_action": protective_action.to_dict() if protective_action is not None else None,
    }
    return canonical_sha256(body)


def sign_protective_verdict_body(
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    fingerprint: str,
    as_of_ts: str,
    decision: str,
    action: str,
    over_limit: bool,
    reason_code: str,
    basis: tuple[dict[str, Any], ...],
    deviation_count: int,
    deviation_ratio: float,
    exposure_units: int,
    thresholds: dict[str, Any],
    wms_staleness_minutes: float,
    wms_fresh: bool,
    takedown_sku_ids: tuple[str, ...],
    suppressed_reason: str | None,
) -> str:
    """Bind the adjudication inputs, thresholds, and chosen action into one deterministic digest."""
    body = {
        "depot_id": depot_id,
        "epoch_id": epoch_id,
        "segment_id": segment_id,
        "fingerprint": fingerprint,
        "as_of_ts": as_of_ts,
        "decision": decision,
        "action": action,
        "over_limit": over_limit,
        "reason_code": reason_code,
        "basis": [dict(item) for item in basis],
        "deviation_count": deviation_count,
        "deviation_ratio": deviation_ratio,
        "exposure_units": exposure_units,
        "thresholds": dict(thresholds),
        "wms_staleness_minutes": wms_staleness_minutes,
        "wms_fresh": wms_fresh,
        "takedown_sku_ids": list(takedown_sku_ids),
        "suppressed_reason": suppressed_reason,
    }
    return canonical_sha256(body)


def _phantom_exposure_basis(discrepancies: tuple[SkuDiscrepancy, ...]) -> tuple[dict[str, Any], ...]:
    """Extract per-SKU phantom sellable exposure evidence used to explain the verdict."""
    basis: list[dict[str, Any]] = []
    for item in discrepancies:
        if item.kind != PHANTOM_SELLABLE_KIND:
            continue
        indexed = item.indexed_value if isinstance(item.indexed_value, dict) else {}
        physical = item.physical_value if isinstance(item.physical_value, dict) else {}
        basis.append(
            {
                "sku_id": item.sku_id,
                "indexed_stock_qty": int(indexed.get("stock_qty", 0)),
                "physical_sellable_qty": int(physical.get("sellable_qty", 0)),
                "safety_floor": int(physical.get("safety_floor", 0)),
            }
        )
    return tuple(basis)


def adjudicate_protective_takedown(
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    fingerprint: str,
    as_of_ts: str,
    discrepancies: tuple[SkuDiscrepancy, ...],
    indexed_visible_count: int,
    config: dict[str, Any],
    wms_observed_ts: str | None,
    already_revoked_skus: frozenset[str],
    apply_takedown: bool,
) -> ProtectiveTakedownVerdict:
    """Decide whether over-limit phantom-sellable drift warrants immediate protective delisting or receipt-only.

    Trade-off encoded here: automatic takedown stops oversell loss instantly but can wrongly hide sellable
    goods when WMS lags in-transit replenishment, so stale WMS evidence blocks auto-takedown; receipt-only
    avoids that false hit at the cost of continuing the oversell until a human resolves it.
    """
    rec_cfg = config.get("reconciliation", {})
    policy = dict(DEFAULT_DEVIATION_POLICY)
    policy.update(dict(rec_cfg.get("deviation_policy", {}) or {}))
    max_count = int(policy["max_phantom_sellable_count"])
    max_ratio = float(policy["max_phantom_sellable_ratio"])
    ratio_min_visible = int(policy["ratio_min_indexed_visible"])
    max_units = int(policy["max_phantom_exposure_units"])
    staleness_limit = float(policy["wms_staleness_minutes"])
    auto_takedown_enabled = bool(policy["auto_protective_takedown"])
    stale_blocks = bool(policy["stale_wms_blocks_auto_takedown"])
    thresholds = {
        "max_phantom_sellable_count": max_count,
        "max_phantom_sellable_ratio": max_ratio,
        "ratio_min_indexed_visible": ratio_min_visible,
        "max_phantom_exposure_units": max_units,
        "wms_staleness_minutes": staleness_limit,
        "auto_protective_takedown": auto_takedown_enabled,
        "stale_wms_blocks_auto_takedown": stale_blocks,
    }

    basis = _phantom_exposure_basis(discrepancies)
    deviation_count = len(basis)
    exposure_units = sum(max(0, int(item["indexed_stock_qty"])) for item in basis)
    denominator = max(1, indexed_visible_count)
    deviation_ratio = round(deviation_count / float(denominator), 6)
    # The ratio cap only makes sense once the catalog is large enough to have a meaningful denominator;
    # tiny depots would otherwise trip 100% on a single phantom and auto-delist sellable goods.
    ratio_breached = indexed_visible_count >= ratio_min_visible and deviation_ratio > max_ratio
    over_limit = deviation_count > max_count or ratio_breached or exposure_units > max_units

    nov = parse_iso_utc(as_of_ts)
    if wms_observed_ts:
        staleness_minutes = round(max(0.0, (nov - parse_iso_utc(wms_observed_ts)).total_seconds() / 60.0), 3)
        wms_fresh = staleness_minutes <= staleness_limit
        basis = basis + (
            {
                "wms_observed_ts": format_iso_utc(parse_iso_utc(wms_observed_ts)),
                "wms_staleness_minutes": staleness_minutes,
                "staleness_limit_minutes": staleness_limit,
            },
        )
    else:
        staleness_minutes = 0.0
        wms_fresh = True

    takedown_targets = tuple(item["sku_id"] for item in _phantom_exposure_basis(discrepancies))
    pending_targets = tuple(sku for sku in takedown_targets if sku not in already_revoked_skus)

    if not over_limit:
        decision = "WITHIN_LIMIT"
        action = "RECEIPT_ONLY"
        reason_code = "DEVIATION_WITHIN_LIMIT"
        rationale = (
            f"偏差 {deviation_count} 个 SKU / 比例 {deviation_ratio:.2%} / 敞口 {exposure_units} 件 "
            f"未超过上限（{max_count} 个、{max_ratio:.0%}（可售基数 ≥{ratio_min_visible} 时生效）、{max_units} 件），"
            "仅保留签名凭证，无需下架。"
        )
        suppressed_reason = None
        applied = False
    elif not auto_takedown_enabled:
        decision = "OVER_LIMIT_HUMAN_REVIEW"
        action = "RECEIPT_ONLY"
        reason_code = "AUTO_TAKEDOWN_DISABLED"
        rationale = "偏差超过上限，但自动保护性下架已被策略关闭，保留凭证并等待人工处置。"
        suppressed_reason = "auto_takedown_disabled_by_policy"
        applied = False
    elif stale_blocks and not wms_fresh:
        decision = "OVER_LIMIT_STALE_WMS"
        action = "RECEIPT_ONLY"
        reason_code = "WMS_STALE_REQUIRES_HUMAN"
        rationale = (
            f"偏差超过上限，但 WMS 库存快照已滞后 {staleness_minutes} 分钟（阈值 {staleness_limit} 分钟），"
            "在途调拨可能尚未入账，自动下架会误伤可卖商品，故仅留凭证等人工复核。"
        )
        suppressed_reason = "wms_snapshot_stale"
        applied = False
    elif apply_takedown and not pending_targets:
        decision = "OVER_LIMIT_PROTECTIVE_TAKEDOWN"
        action = "PROTECTIVE_TAKEDOWN"
        reason_code = "ALREADY_PROTECTED"
        rationale = "偏差超过上限，全部敞口 SKU 已在墓碑中，本次不重复下架，仅补齐幂等凭证。"
        suppressed_reason = None
        applied = False
    elif apply_takedown:
        decision = "OVER_LIMIT_PROTECTIVE_TAKEDOWN"
        action = "PROTECTIVE_TAKEDOWN"
        reason_code = "AUTO_TAKEDOWN_APPLIED"
        rationale = (
            f"偏差 {deviation_count} 个 SKU / 比例 {deviation_ratio:.2%} / 敞口 {exposure_units} 件 超过上限"
            f"（{max_count} 个、{max_ratio:.0%}（可售基数 ≥{ratio_min_visible} 时生效）、{max_units} 件），"
            f"WMS 快照新鲜（滞后 {staleness_minutes} 分钟），"
            "立即保护性下架以阻止超卖。"
        )
        suppressed_reason = None
        applied = True
    else:
        decision = "OVER_LIMIT_PROTECTIVE_TAKEDOWN"
        action = "PROTECTIVE_TAKEDOWN"
        reason_code = "AUTO_TAKEDOWN_NOT_APPLIED"
        rationale = "偏差超过上限并裁定需保护性下架，但本次调用未启用落地下架，需在事务内执行。"
        suppressed_reason = "takedown_not_applied"
        applied = False

    signature = sign_protective_verdict_body(
        depot_id=depot_id,
        epoch_id=epoch_id,
        segment_id=segment_id,
        fingerprint=fingerprint,
        as_of_ts=as_of_ts,
        decision=decision,
        action=action,
        over_limit=over_limit,
        reason_code=reason_code,
        basis=basis,
        deviation_count=deviation_count,
        deviation_ratio=deviation_ratio,
        exposure_units=exposure_units,
        thresholds=thresholds,
        wms_staleness_minutes=staleness_minutes,
        wms_fresh=wms_fresh,
        takedown_sku_ids=takedown_targets,
        suppressed_reason=suppressed_reason,
    )
    return ProtectiveTakedownVerdict(
        decision=decision,
        action=action,
        over_limit=over_limit,
        reason_code=reason_code,
        rationale=rationale,
        basis=basis,
        deviation_count=deviation_count,
        deviation_ratio=deviation_ratio,
        exposure_units=exposure_units,
        thresholds=thresholds,
        wms_staleness_minutes=staleness_minutes,
        wms_fresh=wms_fresh,
        takedown_sku_ids=takedown_targets,
        applied=applied,
        suppressed_reason=suppressed_reason,
        verdict_signature=signature,
    )


def reconcile_segment_against_wms(
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    fingerprint: str,
    segment_payload: dict[str, Any],
    revoked_skus: frozenset[str],
    physical_truth: tuple[DepotInventoryTruth, ...],
    as_of_ts: str,
    config: dict[str, Any],
    wms_observed_ts: str | None = None,
    apply_takedown: bool = False,
) -> tuple[ReconciliationReceipt, ProtectiveTakedownVerdict]:
    """Compare live visible inverted segment SKUs against front-depot physical WMS truth.

    Returns the unsigned receipt body plus the protective-takedown verdict so the caller can apply
    tombstones inside the same SQLite write transaction before counter-signing the final receipt.
    """
    norm_ts = format_iso_utc(parse_iso_utc(as_of_ts))
    rev_cfg = config.get("revocation", {})
    rec_cfg = config.get("reconciliation", {})
    safety_floor = int(rev_cfg.get("safety_stock_floor", 2))
    price_tol = int(rec_cfg.get("price_drift_tolerance_cents", 5))
    shelf_tol = int(rec_cfg.get("shelf_life_drift_minutes", 15))

    visible_docs = compute_visible_indexed_skus(segment_payload, revoked_skus, norm_ts)
    wms_by_sku = {item.sku_id: item for item in physical_truth}
    sellable_wms = {
        sku_id: item for sku_id, item in wms_by_sku.items() if item.sellable_qty > safety_floor
    }

    discrepancies: list[SkuDiscrepancy] = []
    all_sku_ids = sorted(set(visible_docs.keys()) | set(wms_by_sku.keys()))

    for sku_id in all_sku_ids:
        idx_doc = visible_docs.get(sku_id)
        phys = wms_by_sku.get(sku_id)
        phys_sellable = phys is not None and phys.sellable_qty > safety_floor

        if idx_doc is not None and not phys_sellable:
            phys_qty = phys.sellable_qty if phys is not None else 0
            discrepancies.append(
                SkuDiscrepancy(
                    sku_id=sku_id,
                    kind="PHANTOM_SELLABLE",
                    severity="HIGH",
                    indexed_value={"stock_qty": int(idx_doc["stock_qty"]), "visible": True},
                    physical_value={"sellable_qty": phys_qty, "safety_floor": safety_floor},
                    detail=f"SKU {sku_id} is visible in index but WMS sellable_qty={phys_qty} <= floor={safety_floor}",
                )
            )
            continue

        if idx_doc is None and phys_sellable and phys is not None:
            reason = "revoked_by_tombstone" if sku_id in revoked_skus else "absent_or_window_inactive"
            discrepancies.append(
                SkuDiscrepancy(
                    sku_id=sku_id,
                    kind="MISSING_FROM_INDEX",
                    severity="MEDIUM",
                    indexed_value={"visible": False, "reason": reason},
                    physical_value={"sellable_qty": phys.sellable_qty},
                    detail=f"SKU {sku_id} is sellable in WMS (qty={phys.sellable_qty}) but hidden ({reason})",
                )
            )
            continue

        if idx_doc is not None and phys is not None and phys_sellable:
            idx_price = int(idx_doc["price_cents"])
            if abs(idx_price - phys.price_cents) > price_tol:
                discrepancies.append(
                    SkuDiscrepancy(
                        sku_id=sku_id,
                        kind="PRICE_DRIFT",
                        severity="MEDIUM",
                        indexed_value=idx_price,
                        physical_value=phys.price_cents,
                        detail=f"SKU {sku_id} price drift {idx_price} vs WMS {phys.price_cents} cents",
                    )
                )
            idx_shelf = int(idx_doc["shelf_life_minutes"])
            if abs(idx_shelf - phys.shelf_life_minutes) > shelf_tol:
                discrepancies.append(
                    SkuDiscrepancy(
                        sku_id=sku_id,
                        kind="SHELF_LIFE_DRIFT",
                        severity="LOW",
                        indexed_value=idx_shelf,
                        physical_value=phys.shelf_life_minutes,
                        detail=f"SKU {sku_id} shelf life {idx_shelf}m vs WMS {phys.shelf_life_minutes}m",
                    )
                )

    discrepancy_tuple = tuple(discrepancies)
    has_high = any(item.severity == "HIGH" for item in discrepancy_tuple)
    if not discrepancy_tuple:
        status = "RECONCILED_OK"
    elif has_high:
        status = "CRITICAL_DRIFT"
    else:
        status = "MINOR_DRIFT"

    verdict = adjudicate_protective_takedown(
        depot_id=depot_id,
        epoch_id=epoch_id,
        segment_id=segment_id,
        fingerprint=fingerprint,
        as_of_ts=norm_ts,
        discrepancies=discrepancy_tuple,
        indexed_visible_count=len(visible_docs),
        config=config,
        wms_observed_ts=wms_observed_ts,
        already_revoked_skus=revoked_skus,
        apply_takedown=apply_takedown,
    )

    receipt = ReconciliationReceipt(
        receipt_id="",
        depot_id=depot_id,
        epoch_id=epoch_id,
        segment_id=segment_id,
        fingerprint=fingerprint,
        as_of_ts=norm_ts,
        indexed_visible_count=len(visible_docs),
        physical_sellable_count=len(sellable_wms),
        revoked_count=len(revoked_skus),
        status=status,
        discrepancies=discrepancy_tuple,
        receipt_signature="",
        protective_action=verdict,
    )
    return receipt, verdict


def counter_sign_receipt(
    receipt: ReconciliationReceipt,
    revoked_count: int | None = None,
) -> ReconciliationReceipt:
    """Sign (or re-sign) a receipt after any in-transaction protective takedown has been applied."""
    signature = sign_reconciliation_body(
        depot_id=receipt.depot_id,
        epoch_id=receipt.epoch_id,
        segment_id=receipt.segment_id,
        fingerprint=receipt.fingerprint,
        as_of_ts=receipt.as_of_ts,
        indexed_visible_count=receipt.indexed_visible_count,
        physical_sellable_count=receipt.physical_sellable_count,
        revoked_count=receipt.revoked_count if revoked_count is None else revoked_count,
        status=receipt.status,
        discrepancies=receipt.discrepancies,
        protective_action=receipt.protective_action,
    )
    return ReconciliationReceipt(
        receipt_id="rcp-" + signature[:16],
        depot_id=receipt.depot_id,
        epoch_id=receipt.epoch_id,
        segment_id=receipt.segment_id,
        fingerprint=receipt.fingerprint,
        as_of_ts=receipt.as_of_ts,
        indexed_visible_count=receipt.indexed_visible_count,
        physical_sellable_count=receipt.physical_sellable_count,
        revoked_count=receipt.revoked_count if revoked_count is None else revoked_count,
        status=receipt.status,
        discrepancies=receipt.discrepancies,
        receipt_signature=signature,
        protective_action=receipt.protective_action,
    )

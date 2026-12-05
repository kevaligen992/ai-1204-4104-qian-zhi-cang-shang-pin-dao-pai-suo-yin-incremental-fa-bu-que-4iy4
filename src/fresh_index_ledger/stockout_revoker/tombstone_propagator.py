"""Tombstone propagation engine for near-real-time stockout and order-cancel suppression."""

from __future__ import annotations

import sqlite3
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    LedgerError,
    format_iso_utc,
    parse_iso_utc,
)

from .contracts import RevocationBatchReceipt, StockoutNotice


def decide_tombstone_action(
    notice: StockoutNotice,
    safety_stock_floor: int,
    force_cancel_reasons: set[str],
) -> str:
    """Classify a stockout/cancel notice into 'revoke', 'restore', or 'ignore'."""
    reason_key = notice.reason.strip().lower()
    if notice.remaining_qty < 0:
        raise ValueError(f"remaining_qty cannot be negative for notice {notice.notice_id}")
    if reason_key == "replenish":
        if notice.remaining_qty > safety_stock_floor:
            return "restore"
        return "revoke"
    if reason_key in force_cancel_reasons:
        return "revoke"
    if notice.remaining_qty <= safety_stock_floor:
        return "revoke"
    return "ignore"


def _upsert_epoch_tombstone(
    conn: sqlite3.Connection,
    depot_id: str,
    epoch_id: str,
    notice: StockoutNotice,
    target_status: str,
    norm_ts: str,
) -> bool:
    """Apply monotonic sequence-ordered tombstone mutation for one (depot, epoch, sku)."""
    existing = conn.execute(
        """
        SELECT sequence_no, status
        FROM sku_tombstones
        WHERE depot_id = ? AND epoch_id = ? AND sku_id = ?
        """,
        (depot_id, epoch_id, notice.sku_id),
    ).fetchone()
    if existing is not None and notice.sequence_no <= int(existing["sequence_no"]):
        return False

    conn.execute(
        """
        INSERT INTO sku_tombstones (
            depot_id, epoch_id, sku_id, status, reason,
            remaining_qty, order_id, sequence_no, reported_ts
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(depot_id, epoch_id, sku_id) DO UPDATE SET
            status = excluded.status,
            reason = excluded.reason,
            remaining_qty = excluded.remaining_qty,
            order_id = excluded.order_id,
            sequence_no = excluded.sequence_no,
            reported_ts = excluded.reported_ts
        """,
        (
            depot_id,
            epoch_id,
            notice.sku_id,
            target_status,
            notice.reason.strip().lower(),
            notice.remaining_qty,
            notice.order_id,
            notice.sequence_no,
            norm_ts,
        ),
    )
    return True


def _notice_already_applied(
    conn: sqlite3.Connection,
    depot_id: str,
    epoch_id: str,
    notice_id: str,
) -> bool:
    """Check the revocation notice ledger so a retried batch cannot double-apply or double-count."""
    row = conn.execute(
        """
        SELECT notice_id FROM revocation_notice_ledger
        WHERE depot_id = ? AND epoch_id = ? AND notice_id = ?
        """,
        (depot_id, epoch_id, notice_id),
    ).fetchone()
    return row is not None


def _record_applied_notice(
    conn: sqlite3.Connection,
    depot_id: str,
    epoch_id: str,
    notice: StockoutNotice,
    target_status: str,
    applied_ts: str,
) -> None:
    """Persist an applied notice id so later retries of the same batch are idempotent."""
    conn.execute(
        """
        INSERT OR IGNORE INTO revocation_notice_ledger (
            depot_id, epoch_id, notice_id, sku_id, status, sequence_no, applied_ts
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (depot_id, epoch_id, notice.notice_id, notice.sku_id, target_status, notice.sequence_no, applied_ts),
    )


def apply_revocation_batch(
    store: EpochLedgerStore,
    depot_id: str,
    notices: tuple[StockoutNotice, ...],
    propagate_to_scheduled: bool = True,
) -> RevocationBatchReceipt:
    """Persist stockout/cancel tombstones atomically and bump active depot fingerprint."""
    with store.write_transaction() as conn:
        return apply_revocation_batch_in_transaction(
            store=store,
            conn=conn,
            depot_id=depot_id,
            notices=notices,
            propagate_to_scheduled=propagate_to_scheduled,
        )


def apply_revocation_batch_in_transaction(
    store: EpochLedgerStore,
    conn: sqlite3.Connection,
    depot_id: str,
    notices: tuple[StockoutNotice, ...],
    propagate_to_scheduled: bool = True,
) -> RevocationBatchReceipt:
    """Apply tombstones on a caller-owned write transaction so reconciliation can revoke atomically."""
    rev_cfg: dict[str, Any] = store.config.get("revocation", {})
    safety_floor = int(rev_cfg.get("safety_stock_floor", 2))
    force_reasons = {str(r).strip().lower() for r in rev_cfg.get("force_cancel_reasons", ())}

    ordered_notices = sorted(notices, key=lambda n: (n.sequence_no, n.notice_id))
    revoked_skus: list[str] = []
    restored_skus: list[str] = []
    skipped_stale: list[str] = []
    duplicated: list[str] = []
    ignored_above_floor: list[str] = []

    pointer = conn.execute(
        """
        SELECT active_epoch_id, active_segment_id, tombstone_version, cache_generation, fingerprint
        FROM depot_epochs
        WHERE depot_id = ?
        """,
        (depot_id,),
    ).fetchone()
    if pointer is None:
        raise LedgerError(f"Cannot apply revocations: depot {depot_id} has no active epoch")

    active_epoch_id = str(pointer["active_epoch_id"])
    active_segment_id = str(pointer["active_segment_id"])
    tombstone_ver = int(pointer["tombstone_version"])
    cache_gen = int(pointer["cache_generation"])
    current_fingerprint = str(pointer["fingerprint"])

    seg_row = conn.execute(
        "SELECT sha256_digest FROM segment_catalog WHERE segment_id = ?",
        (active_segment_id,),
    ).fetchone()
    seg_digest = str(seg_row["sha256_digest"]) if seg_row is not None else active_segment_id

    target_epochs = [active_epoch_id]
    if propagate_to_scheduled:
        sched_rows = conn.execute(
            """
            SELECT epoch_id FROM epoch_history
            WHERE depot_id = ? AND status = 'scheduled'
            ORDER BY window_start_ts ASC
            """,
            (depot_id,),
        ).fetchall()
        target_epochs.extend(str(r["epoch_id"]) for r in sched_rows)

    mutations = 0
    latest_ts = ""
    for notice in ordered_notices:
        if notice.depot_id != depot_id:
            raise LedgerError(
                f"Notice {notice.notice_id} depot={notice.depot_id} does not match target depot={depot_id}"
            )
        norm_ts = format_iso_utc(parse_iso_utc(notice.reported_ts))
        if norm_ts > latest_ts:
            latest_ts = norm_ts

        action = decide_tombstone_action(notice, safety_floor, force_reasons)
        if action == "ignore":
            ignored_above_floor.append(notice.notice_id)
            continue

        target_status = "revoked" if action == "revoke" else "restored"
        applied_any = False
        for ep_id in target_epochs:
            if _notice_already_applied(conn, depot_id, ep_id, notice.notice_id):
                continue
            if _upsert_epoch_tombstone(conn, depot_id, ep_id, notice, target_status, norm_ts):
                applied_any = True
                _record_applied_notice(conn, depot_id, ep_id, notice, target_status, norm_ts)

        if not applied_any:
            if any(_notice_already_applied(conn, depot_id, ep_id, notice.notice_id) for ep_id in target_epochs):
                # Retried notice: surface the effective state for callers, but do not mutate or re-count.
                duplicated.append(notice.notice_id)
                if target_status == "revoked" and notice.sku_id not in revoked_skus:
                    revoked_skus.append(notice.sku_id)
                elif target_status == "restored" and notice.sku_id not in restored_skus:
                    restored_skus.append(notice.sku_id)
            else:
                skipped_stale.append(notice.notice_id)
            continue

        mutations += 1
        if target_status == "revoked":
            if notice.sku_id not in revoked_skus:
                revoked_skus.append(notice.sku_id)
        else:
            if notice.sku_id not in restored_skus:
                restored_skus.append(notice.sku_id)

    if mutations > 0:
        tombstone_ver += mutations
        cache_gen += 1
        current_fingerprint = store.compute_depot_fingerprint(
            depot_id=depot_id,
            epoch_id=active_epoch_id,
            segment_sha256=seg_digest,
            tombstone_version=tombstone_ver,
            cache_generation=cache_gen,
        )
        conn.execute(
            """
            UPDATE depot_epochs
            SET tombstone_version = ?, cache_generation = ?, fingerprint = ?, updated_ts = ?
            WHERE depot_id = ?
            """,
            (tombstone_ver, cache_gen, current_fingerprint, latest_ts, depot_id),
        )
        conn.execute(
            "DELETE FROM query_cache_registry WHERE depot_id = ? AND cache_generation < ?",
            (depot_id, cache_gen),
        )

    return RevocationBatchReceipt(
        depot_id=depot_id,
        active_epoch_id=active_epoch_id,
        propagated_epoch_ids=tuple(target_epochs),
        revoked_skus=tuple(revoked_skus),
        restored_skus=tuple(restored_skus),
        skipped_stale_notices=tuple(skipped_stale),
        duplicated_notices=tuple(duplicated),
        ignored_above_floor_notices=tuple(ignored_above_floor),
        tombstone_version=tombstone_ver,
        cache_generation=cache_gen,
        new_fingerprint=current_fingerprint,
    )

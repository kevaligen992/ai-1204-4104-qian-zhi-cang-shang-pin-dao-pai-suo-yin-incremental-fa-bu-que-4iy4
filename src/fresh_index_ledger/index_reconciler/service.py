"""Service facade for depot reconciliation receipts and rollback audit trail queries."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    LedgerError,
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
    read_segment_verified,
)
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.shard_rollback.service import ShardRollbackService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService

from .contracts import (
    AuditTrailSummary,
    DepotInventoryTruth,
    ProtectiveTakedownVerdict,
    ReconciliationReceipt,
    SkuDiscrepancy,
)
from .ledger_auditor import (
    PROTECTIVE_REASON,
    counter_sign_receipt,
    reconcile_segment_against_wms,
    sign_reconciliation_body,
)


@dataclass(frozen=True)
class _DepotSnapshot:
    """One consistent warehouse batch: pointer, segment payload, and tombstones read under one snapshot."""

    depot_id: str
    active_epoch_id: str
    active_segment_id: str
    version: int
    tombstone_version: int
    cache_generation: int
    fingerprint: str
    segment_sha256: str
    segment_payload: dict[str, Any]
    revoked_skus: frozenset[str]


def _receipt_from_payload(payload: dict[str, Any]) -> ReconciliationReceipt:
    """Hydrate a persisted receipt payload back into a typed receipt for idempotent replay."""
    action_raw = payload.get("protective_action")
    action = ProtectiveTakedownVerdict(**action_raw) if action_raw else None
    return ReconciliationReceipt(
        receipt_id=str(payload["receipt_id"]),
        depot_id=str(payload["depot_id"]),
        epoch_id=str(payload["epoch_id"]),
        segment_id=str(payload["segment_id"]),
        fingerprint=str(payload["fingerprint"]),
        as_of_ts=str(payload["as_of_ts"]),
        indexed_visible_count=int(payload["indexed_visible_count"]),
        physical_sellable_count=int(payload["physical_sellable_count"]),
        revoked_count=int(payload["revoked_count"]),
        status=str(payload["status"]),
        discrepancies=IndexReconcilerService.deserialize_discrepancies(payload.get("discrepancies", [])),
        receipt_signature=str(payload["receipt_signature"]),
        protective_action=action,
    )


class IndexReconcilerService:
    """Reconciles live searchable postings with WMS inventory and records signed receipts."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store
        self._epochs = EpochActivatorService(store)
        self._segments = InvertedSegmentService(store)
        self._revoker = StockoutRevokerService(store)
        self._rollback = ShardRollbackService(store)

    # -- consistent batch reads -------------------------------------------------

    def _load_snapshot_from_conn(self, conn: sqlite3.Connection, depot_id: str) -> _DepotSnapshot:
        """Read pointer, segment digest, and active tombstones from a single connection/snapshot."""
        pointer = conn.execute(
            """
            SELECT active_epoch_id, active_segment_id, version, tombstone_version,
                   cache_generation, fingerprint
            FROM depot_epochs
            WHERE depot_id = ?
            """,
            (depot_id,),
        ).fetchone()
        if pointer is None:
            raise LedgerError(f"Cannot reconcile depot {depot_id}: no active epoch found")

        seg_row = conn.execute(
            "SELECT segment_path, sha256_digest FROM segment_catalog WHERE segment_id = ?",
            (pointer["active_segment_id"],),
        ).fetchone()
        if seg_row is None:
            raise LedgerError(f"Active segment missing from catalog for depot {depot_id}")

        tombstone_set = self._revoker.get_active_tombstones_from_conn(
            conn,
            depot_id,
            str(pointer["active_epoch_id"]),
        )
        return _DepotSnapshot(
            depot_id=depot_id,
            active_epoch_id=str(pointer["active_epoch_id"]),
            active_segment_id=str(pointer["active_segment_id"]),
            version=int(pointer["version"]),
            tombstone_version=int(pointer["tombstone_version"]),
            cache_generation=int(pointer["cache_generation"]),
            fingerprint=str(pointer["fingerprint"]),
            segment_sha256=str(seg_row["sha256_digest"]),
            segment_payload=read_segment_verified(
                Path(str(seg_row["segment_path"])),
                str(seg_row["sha256_digest"]),
            ),
            revoked_skus=tombstone_set.revoked_sku_ids,
        )

    def snapshot_active_batch(self, depot_id: str) -> dict[str, Any]:
        """Expose the exact warehouse batch (epoch/segment/fingerprint/tombstones) used for reconciliation."""
        with self.store.read_session() as conn:
            snap = self._load_snapshot_from_conn(conn, depot_id)
        return {
            "depot_id": depot_id,
            "epoch_id": snap.active_epoch_id,
            "segment_id": snap.active_segment_id,
            "version": snap.version,
            "tombstone_version": snap.tombstone_version,
            "cache_generation": snap.cache_generation,
            "fingerprint": snap.fingerprint,
            "revoked_skus": sorted(snap.revoked_skus),
        }

    # -- reconciliation ---------------------------------------------------------

    def _normalize_truth(
        self,
        physical_skus: list[dict[str, Any]] | tuple[DepotInventoryTruth, ...],
    ) -> tuple[DepotInventoryTruth, ...]:
        truth_items: list[DepotInventoryTruth] = []
        for row in physical_skus:
            if isinstance(row, DepotInventoryTruth):
                truth_items.append(row)
            else:
                truth_items.append(
                    DepotInventoryTruth(
                        sku_id=str(row["sku_id"]),
                        sellable_qty=int(row["sellable_qty"]),
                        price_cents=int(row["price_cents"]),
                        shelf_life_minutes=int(row["shelf_life_minutes"]),
                    )
                )
        return tuple(truth_items)

    @staticmethod
    def _reconciliation_key(
        depot_id: str,
        epoch_id: str,
        as_of_ts: str,
        wms_observed_ts: str | None,
        truth_items: tuple[DepotInventoryTruth, ...],
    ) -> str:
        """Stable idempotency key: depot + epoch + observation instants + sorted WMS truth."""
        return canonical_sha256(
            {
                "depot_id": depot_id,
                "epoch_id": epoch_id,
                "as_of_ts": as_of_ts,
                "wms_observed_ts": wms_observed_ts,
                "physical": [item.to_dict() for item in sorted(truth_items, key=lambda t: t.sku_id)],
            }
        )[:32]

    def _replay_existing_receipt(
        self,
        conn: sqlite3.Connection,
        depot_id: str,
        epoch_id: str,
        reconciliation_key: str,
    ) -> ReconciliationReceipt | None:
        row = conn.execute(
            """
            SELECT payload_json FROM reconciliation_receipts
            WHERE depot_id = ? AND epoch_id = ? AND reconciliation_key = ?
            """,
            (depot_id, epoch_id, reconciliation_key),
        ).fetchone()
        if row is None:
            return None
        return _receipt_from_payload(json.loads(row["payload_json"]))

    def reconcile_depot(
        self,
        depot_id: str,
        physical_skus: list[dict[str, Any]] | tuple[DepotInventoryTruth, ...],
        as_of_ts: str,
        wms_observed_ts: str | None = None,
        apply_takedown: bool = True,
    ) -> ReconciliationReceipt:
        """Compute, adjudicate, atomically apply any takedown, sign, and persist one reconciliation receipt."""
        norm_as_of = format_iso_utc(parse_iso_utc(as_of_ts))
        norm_observed = format_iso_utc(parse_iso_utc(wms_observed_ts)) if wms_observed_ts else None
        truth_items = self._normalize_truth(physical_skus)

        with self.store.write_transaction() as conn:
            snap = self._load_snapshot_from_conn(conn, depot_id)
            reconciliation_key = self._reconciliation_key(
                depot_id=depot_id,
                epoch_id=snap.active_epoch_id,
                as_of_ts=norm_as_of,
                wms_observed_ts=norm_observed,
                truth_items=truth_items,
            )

            existing = self._replay_existing_receipt(conn, depot_id, snap.active_epoch_id, reconciliation_key)
            if existing is not None:
                # A retried reconciliation reuses the signed voucher instead of re-taking down or re-recording.
                return existing

            receipt, verdict = reconcile_segment_against_wms(
                depot_id=depot_id,
                epoch_id=snap.active_epoch_id,
                segment_id=snap.active_segment_id,
                fingerprint=snap.fingerprint,
                segment_payload=snap.segment_payload,
                revoked_skus=snap.revoked_skus,
                physical_truth=truth_items,
                as_of_ts=norm_as_of,
                config=self.store.config,
                wms_observed_ts=norm_observed,
                apply_takedown=apply_takedown,
            )

            if verdict.applied and verdict.takedown_sku_ids:
                receipt = self._apply_protective_takedown(
                    conn=conn,
                    snap=snap,
                    receipt=receipt,
                    verdict=verdict,
                    as_of_ts=norm_as_of,
                )
            else:
                receipt = counter_sign_receipt(receipt)

            self._persist_receipt(conn, receipt, reconciliation_key, norm_as_of)

        return receipt

    def _apply_protective_takedown(
        self,
        conn: sqlite3.Connection,
        snap: _DepotSnapshot,
        receipt: ReconciliationReceipt,
        verdict: ProtectiveTakedownVerdict,
        as_of_ts: str,
    ) -> ReconciliationReceipt:
        """Write tombstones inside the reconciliation transaction and re-sign against the verdict."""
        max_seq_row = conn.execute(
            """
            SELECT COALESCE(MAX(sequence_no), 0) AS max_seq FROM sku_tombstones
            WHERE depot_id = ? AND epoch_id = ?
            """,
            (snap.depot_id, snap.active_epoch_id),
        ).fetchone()
        base_seq = int(max_seq_row["max_seq"]) if max_seq_row is not None else 0

        notices = [
            {
                "notice_id": f"reconcile-protect-{sku_id}",
                "depot_id": snap.depot_id,
                "sku_id": sku_id,
                "reason": PROTECTIVE_REASON,
                "remaining_qty": 0,
                "order_id": "",
                "sequence_no": base_seq + idx + 1,
                "reported_ts": as_of_ts,
            }
            for idx, sku_id in enumerate(verdict.takedown_sku_ids)
        ]
        # Applies into active + scheduled epochs, rotates the fingerprint, and purges stale query cache
        # so the takedown is reflected in the very next search on the same warehouse batch.
        self._revoker.revoke_batch_in_transaction(
            conn=conn,
            depot_id=snap.depot_id,
            raw_notices=notices,
        )
        # The receipt keeps the pre-takedown observation counts it was computed from (same batch), while
        # protective_action records that delisting followed; re-signing binds the final verdict digest.
        return counter_sign_receipt(receipt)

    def _persist_receipt(
        self,
        conn: sqlite3.Connection,
        receipt: ReconciliationReceipt,
        reconciliation_key: str,
        created_ts: str,
    ) -> None:
        conn.execute(
            """
            INSERT OR REPLACE INTO reconciliation_receipts (
                receipt_id, depot_id, epoch_id, as_of_ts,
                indexed_visible_count, physical_sellable_count,
                discrepancy_count, status, receipt_signature, payload_json,
                reconciliation_key, created_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                receipt.receipt_id,
                receipt.depot_id,
                receipt.epoch_id,
                receipt.as_of_ts,
                receipt.indexed_visible_count,
                receipt.physical_sellable_count,
                len(receipt.discrepancies),
                receipt.status,
                receipt.receipt_signature,
                json.dumps(receipt.to_dict(), ensure_ascii=False, sort_keys=True),
                reconciliation_key,
                created_ts,
            ),
        )

    def verify_receipt_signature(self, receipt: ReconciliationReceipt) -> bool:
        """Recompute cryptographic digest to confirm a reconciliation receipt has not been altered."""
        expected = sign_reconciliation_body(
            depot_id=receipt.depot_id,
            epoch_id=receipt.epoch_id,
            segment_id=receipt.segment_id,
            fingerprint=receipt.fingerprint,
            as_of_ts=receipt.as_of_ts,
            indexed_visible_count=receipt.indexed_visible_count,
            physical_sellable_count=receipt.physical_sellable_count,
            revoked_count=receipt.revoked_count,
            status=receipt.status,
            discrepancies=receipt.discrepancies,
            protective_action=receipt.protective_action,
        )
        return expected == receipt.receipt_signature

    def build_audit_trail(self, depot_id: str, limit: int = 20) -> AuditTrailSummary:
        """Aggregate epoch history, rollbacks, active tombstones, and signed receipts."""
        with self.store.read_session() as conn:
            pointer = conn.execute(
                "SELECT * FROM depot_epochs WHERE depot_id = ?",
                (depot_id,),
            ).fetchone()
            if pointer is None:
                raise LedgerError(f"No audit trail available for depot {depot_id}")
            tombstones = self._revoker.get_active_tombstones_from_conn(conn, depot_id)

        history = self._epochs.list_epoch_history(depot_id)
        rollbacks = self._rollback.list_rollback_journal(depot_id)

        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT payload_json FROM reconciliation_receipts
                WHERE depot_id = ?
                ORDER BY created_ts DESC, receipt_id DESC
                LIMIT ?
                """,
                (depot_id, limit),
            ).fetchall()
        receipts = tuple(json.loads(r["payload_json"]) for r in rows)

        return AuditTrailSummary(
            depot_id=depot_id,
            active_epoch_id=str(pointer["active_epoch_id"]),
            active_fingerprint=str(pointer["fingerprint"]),
            epoch_history=tuple(history),
            rollback_events=tuple(rollbacks),
            active_tombstones=tuple(entry.to_dict() for entry in tombstones.entries),
            recent_receipts=receipts,
        )

    @staticmethod
    def deserialize_discrepancies(raw_list: list[dict[str, Any]]) -> tuple[SkuDiscrepancy, ...]:
        """Reconstruct typed SkuDiscrepancy records from serialized JSON payloads."""
        return tuple(
            SkuDiscrepancy(
                sku_id=str(item["sku_id"]),
                kind=str(item["kind"]),
                severity=str(item["severity"]),
                indexed_value=item["indexed_value"],
                physical_value=item["physical_value"],
                detail=str(item["detail"]),
            )
            for item in raw_list
        )

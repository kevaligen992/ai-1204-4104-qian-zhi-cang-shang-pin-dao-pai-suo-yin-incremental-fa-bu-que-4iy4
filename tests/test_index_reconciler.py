"""Unit tests for M7 index_reconciler covering WMS inventory diffs, signed receipts, and audit trail."""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from fresh_index_ledger.core.epoch_db import EpochLedgerStore, LedgerError, load_depot_config
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.index_reconciler.service import IndexReconcilerService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.posting_query_engine.contracts import DepotSearchRequest
from fresh_index_ledger.posting_query_engine.service import PostingQueryService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService


class TestIndexReconciler(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)
        self.revoker = StockoutRevokerService(self.store)
        self.reconciler = IndexReconcilerService(self.store)
        self.engine = PostingQueryService(self.store)

        deltas = (
            SkuDeltaEvent(
                event_id="e1",
                depot_id="SH-PD-07",
                sku_id="SKU-MILK",
                sku_code="MLK1",
                op="upsert",
                sequence_no=1,
                title="低温鲜牛奶",
                category="低温乳品",
                tags=("鲜奶",),
                price_cents=1990,
                stock_qty=30,
                shelf_life_minutes=4320,
                event_ts="2026-12-04T07:55:00Z",
                price_effective_ts="2026-12-04T07:55:00Z",
                window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
            ),
            SkuDeltaEvent(
                event_id="e2",
                depot_id="SH-PD-07",
                sku_id="SKU-FISH",
                sku_code="FSH1",
                op="upsert",
                sequence_no=2,
                title="冰鲜挪威三文鱼",
                category="海鲜水产",
                tags=("三文鱼",),
                price_cents=5990,
                stock_qty=12,
                shelf_life_minutes=720,
                event_ts="2026-12-04T07:56:00Z",
                price_effective_ts="2026-12-04T07:56:00Z",
                window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
            ),
        )
        seg = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-1", "2026-12-04T08:00:00Z", deltas)
        ).manifest
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg.segment_id, "2026-12-04T08:00:00Z", "2026-12-04T16:00:00Z", 0, "2026-12-04T08:00:00Z")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_clean_reconciliation_after_stockout_revocation(self) -> None:
        """Once stocked-out SKU is revoked, reconciliation against WMS truth passes with RECONCILED_OK."""
        self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "rev-fish",
                    "sku_id": "SKU-FISH",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-1",
                    "sequence_no": 5,
                    "reported_ts": "2026-12-04T08:10:00Z",
                }
            ],
        )
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        self.assertEqual(receipt.status, "RECONCILED_OK")
        self.assertEqual(receipt.indexed_visible_count, 1)
        self.assertEqual(receipt.physical_sellable_count, 1)
        self.assertEqual(len(receipt.discrepancies), 0)
        self.assertTrue(self.reconciler.verify_receipt_signature(receipt))

    def test_detects_phantom_sellable_sku_as_critical_drift(self) -> None:
        """Unrevoked SKU with zero WMS stock is flagged as HIGH severity PHANTOM_SELLABLE."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        self.assertEqual(receipt.status, "CRITICAL_DRIFT")
        self.assertEqual(receipt.discrepancies[0].kind, "PHANTOM_SELLABLE")
        self.assertEqual(receipt.discrepancies[0].sku_id, "SKU-FISH")

    def test_detects_missing_from_index_and_price_shelf_drift(self) -> None:
        """Detects MISSING_FROM_INDEX, PRICE_DRIFT, and SHELF_LIFE_DRIFT simultaneously."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 2290, "shelf_life_minutes": 4100},
                {"sku_id": "SKU-FISH", "sellable_qty": 10, "price_cents": 5990, "shelf_life_minutes": 720},
                {"sku_id": "SKU-NEW-WMS", "sellable_qty": 15, "price_cents": 990, "shelf_life_minutes": 1440},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        self.assertEqual(receipt.status, "MINOR_DRIFT")
        kinds = {d.kind for d in receipt.discrepancies}
        self.assertEqual(kinds, {"PRICE_DRIFT", "SHELF_LIFE_DRIFT", "MISSING_FROM_INDEX"})

    def test_signature_verification_detects_tampered_receipt(self) -> None:
        """Altering any receipt field invalidates verify_receipt_signature."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 10, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        tampered = replace(receipt, indexed_visible_count=99)
        self.assertFalse(self.reconciler.verify_receipt_signature(tampered))

    def test_audit_trail_aggregates_history_and_rejects_unknown_depot(self) -> None:
        """build_audit_trail consolidates epoch history and persisted receipts; missing depot raises LedgerError."""
        self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 10, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        summary = self.reconciler.build_audit_trail("SH-PD-07")
        self.assertEqual(summary.active_epoch_id, "ep-1")
        self.assertEqual(len(summary.epoch_history), 1)
        self.assertEqual(len(summary.recent_receipts), 1)
        with self.assertRaises(LedgerError):
            self.reconciler.build_audit_trail("UNKNOWN-DEPOT")

    # -- protective takedown adjudication --------------------------------------

    def _phantom_truth(self) -> list[dict[str, object]]:
        """WMS truth where both indexed SKUs are at zero stock, producing 2 phantom sellables."""
        return [
            {"sku_id": "SKU-MILK", "sellable_qty": 0, "price_cents": 1990, "shelf_life_minutes": 4320},
            {"sku_id": "SKU-FISH", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
        ]

    def _activate_low_exposure_epoch(self, sku_id: str, stock_qty: int) -> None:
        """Publish a fresh single-SKU epoch on a distinct half-open window to bound phantom exposure."""
        delta = SkuDeltaEvent(
            event_id=f"ev-low-{sku_id}",
            depot_id="SH-PD-07",
            sku_id=sku_id,
            sku_code=sku_id.replace("SKU-", ""),
            op="upsert",
            sequence_no=1,
            title="低温鲜牛奶",
            category="低温乳品",
            tags=("鲜奶",),
            price_cents=1990,
            stock_qty=stock_qty,
            shelf_life_minutes=4320,
            event_ts="2026-12-04T07:55:00Z",
            price_effective_ts="2026-12-04T07:55:00Z",
            window=EffectiveWindow("2026-12-04T16:00:00Z", "2026-12-04T20:00:00Z"),
        )
        seg = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-low", "2026-12-04T15:55:00Z", (delta,))
        ).manifest
        self.activator.activate_epoch(
            EpochCandidate(
                "SH-PD-07", "ep-low", seg.segment_id, "2026-12-04T16:00:00Z", "2026-12-04T20:00:00Z", 1, "2026-12-04T08:00:00Z"
            )
        )
        self._low_epoch_as_of = "2026-12-04T16:05:00Z"

    def test_within_limit_deviation_keeps_receipt_only(self) -> None:
        """A single low-exposure phantom SKU stays under the count/ratio/units caps, so only a receipt is kept."""
        self._activate_low_exposure_epoch("SKU-MILK", 3)
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [{"sku_id": "SKU-MILK", "sellable_qty": 0, "price_cents": 1990, "shelf_life_minutes": 4320}],
            as_of_ts=self._low_epoch_as_of,
            wms_observed_ts="2026-12-04T16:04:00Z",
        )
        verdict = receipt.protective_action
        assert verdict is not None
        self.assertEqual(verdict.decision, "WITHIN_LIMIT")
        self.assertEqual(verdict.action, "RECEIPT_ONLY")
        self.assertEqual(verdict.reason_code, "DEVIATION_WITHIN_LIMIT")
        self.assertFalse(verdict.applied)
        self.assertTrue(self.reconciler.verify_receipt_signature(receipt))
        self.assertEqual(self.revoker.get_active_tombstones("SH-PD-07").revoked_sku_ids, frozenset())

    def test_over_limit_fresh_wms_triggers_protective_takedown_immediately(self) -> None:
        """2 phantom SKUs / 100% ratio exceeds caps with fresh WMS, so both are delisted in the same batch."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            self._phantom_truth(),
            as_of_ts="2026-12-04T08:15:00Z",
            wms_observed_ts="2026-12-04T08:14:00Z",
        )
        verdict = receipt.protective_action
        assert verdict is not None
        self.assertTrue(verdict.over_limit)
        self.assertEqual(verdict.decision, "OVER_LIMIT_PROTECTIVE_TAKEDOWN")
        self.assertEqual(verdict.reason_code, "AUTO_TAKEDOWN_APPLIED")
        self.assertEqual(verdict.action, "PROTECTIVE_TAKEDOWN")
        self.assertTrue(verdict.applied)
        self.assertEqual(verdict.takedown_sku_ids, ("SKU-FISH", "SKU-MILK"))
        self.assertIn("超过上限", verdict.rationale)
        self.assertTrue(verdict.verdict_signature)
        self.assertTrue(self.reconciler.verify_receipt_signature(receipt))
        active = self.revoker.get_active_tombstones("SH-PD-07")
        self.assertEqual(active.revoked_sku_ids, frozenset({"SKU-FISH", "SKU-MILK"}))
        self.assertGreater(active.tombstone_version, 0)

        # Fingerprint rotates, so the same batch's next search cannot serve a stale cache.
        search = self.engine.search_depot(DepotSearchRequest("SH-PD-07", "鲜牛奶", "2026-12-04T08:16:00Z"))
        self.assertFalse(search.cache_hit)
        self.assertTrue(search.empty_hit)

    def test_stale_wms_snapshot_blocks_auto_takedown_to_avoid_false_delist(self) -> None:
        """Lagging WMS evidence (in-transit transfer) forces receipt-only so sellable SKUs are not wrongly hidden."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            self._phantom_truth(),
            as_of_ts="2026-12-04T08:15:00Z",
            wms_observed_ts="2026-12-04T07:20:00Z",
        )
        verdict = receipt.protective_action
        assert verdict is not None
        self.assertTrue(verdict.over_limit)
        self.assertFalse(verdict.wms_fresh)
        self.assertEqual(verdict.decision, "OVER_LIMIT_STALE_WMS")
        self.assertEqual(verdict.action, "RECEIPT_ONLY")
        self.assertEqual(verdict.suppressed_reason, "wms_snapshot_stale")
        self.assertFalse(verdict.applied)
        self.assertIn("滞后", verdict.rationale)
        self.assertTrue(self.reconciler.verify_receipt_signature(receipt))
        self.assertEqual(self.revoker.get_active_tombstones("SH-PD-07").revoked_sku_ids, frozenset())

        # The SKU really is still sellable in index terms; receipt-only keeps both visible for humans to audit.
        search = self.engine.search_depot(DepotSearchRequest("SH-PD-07", "鲜牛奶", "2026-12-04T08:16:00Z"))
        self.assertEqual(sorted(hit.sku_id for hit in search.hits), ["SKU-FISH", "SKU-MILK"])

    def test_policy_can_disable_auto_takedown_and_force_human_review(self) -> None:
        """When auto takedown is disabled by policy, over-limit drift yields a signed human-review voucher."""
        cfg = load_depot_config()
        cfg["reconciliation"] = dict(cfg["reconciliation"])
        cfg["reconciliation"]["deviation_policy"] = {
            "auto_protective_takedown": False,
            "stale_wms_blocks_auto_takedown": True,
        }
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments", config=cfg)
        segmenter = InvertedSegmentService(store)
        activator = EpochActivatorService(store)
        revoker = StockoutRevokerService(store)
        reconciler = IndexReconcilerService(store)
        delta = SkuDeltaEvent(
            event_id="ev-x",
            depot_id="SH-PD-07",
            sku_id="SKU-MILK",
            sku_code="MLK",
            op="upsert",
            sequence_no=1,
            title="低温鲜牛奶",
            category="低温乳品",
            tags=("鲜奶",),
            price_cents=1990,
            stock_qty=30,
            shelf_life_minutes=4320,
            event_ts="2026-12-04T07:55:00Z",
            price_effective_ts="2026-12-04T07:55:00Z",
            window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
        )
        seg = segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-1", "2026-12-04T08:00:00Z", (delta,))
        ).manifest
        activator.activate_epoch(
            EpochCandidate(
                "SH-PD-07", "ep-1", seg.segment_id, "2026-12-04T08:00:00Z", "2026-12-04T16:00:00Z", 0, "2026-12-04T08:00:00Z"
            )
        )
        receipt = reconciler.reconcile_depot(
            "SH-PD-07",
            [{"sku_id": "SKU-MILK", "sellable_qty": 0, "price_cents": 1990, "shelf_life_minutes": 4320}],
            as_of_ts="2026-12-04T08:15:00Z",
            wms_observed_ts="2026-12-04T08:14:00Z",
        )
        verdict = receipt.protective_action
        assert verdict is not None
        self.assertEqual(verdict.decision, "OVER_LIMIT_HUMAN_REVIEW")
        self.assertEqual(verdict.suppressed_reason, "auto_takedown_disabled_by_policy")
        self.assertFalse(verdict.applied)
        self.assertEqual(revoker.get_active_tombstones("SH-PD-07").revoked_sku_ids, frozenset())
        self.assertTrue(reconciler.verify_receipt_signature(receipt))

    def test_reconciliation_retry_is_idempotent_without_duplicate_takedown_or_receipt(self) -> None:
        """Replaying the same reconciliation reuses the signed voucher and never re-applies tombstones."""
        kwargs = {
            "physical_skus": self._phantom_truth(),
            "as_of_ts": "2026-12-04T08:15:00Z",
            "wms_observed_ts": "2026-12-04T08:14:00Z",
        }
        first = self.reconciler.reconcile_depot("SH-PD-07", **kwargs)
        tombstone_version_first = self.revoker.get_active_tombstones("SH-PD-07").tombstone_version

        second = self.reconciler.reconcile_depot("SH-PD-07", **kwargs)
        third = self.reconciler.reconcile_depot("SH-PD-07", **kwargs)

        self.assertEqual(second.receipt_id, first.receipt_id)
        self.assertEqual(third.receipt_id, first.receipt_id)
        self.assertEqual(second.protective_action.applied, first.protective_action.applied)
        self.assertEqual(self.revoker.get_active_tombstones("SH-PD-07").tombstone_version, tombstone_version_first)

        letters = self.reconciler.build_audit_trail("SH-PD-07")
        self.assertEqual(len(letters.recent_receipts), 1)


if __name__ == "__main__":
    unittest.main()

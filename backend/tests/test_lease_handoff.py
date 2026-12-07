"""交班重放与租约轮次一致性测试。

覆盖同一轮办理（领取/续约/清理/回执）的统一时点与持有人判断：
* 续约写入成功但回包丢失，超期清理与他人接领后，同一续约请求只能回读原结果；
* 旧回执可查验历史，不能修改新持有人的有效轮次；
* 重启后按轮次与事件流能对上实际生效的时刻。
"""
from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import dispatch_business as dbiz
from app.dispatch_business import (
    AckRequest,
    ClaimRequest,
    DispatchRequest,
    LeaseRenewRequest,
    acknowledge_task,
    auto_release_expired,
    claim_task,
    create_dispatch,
    inspect_lease_receipt,
    lease_history,
    renew_lease,
)


class LeaseHandoffTests(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = str(Path(self.temp) / "dispatch.sqlite3")
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": self.db_path}))
        created = create_dispatch(DispatchRequest(
            task_type="监察任务", task_ref="HANDOFF-1", message="交班任务", priority=1,
        ))
        self.task_id = created["task_id"]

    def _raw_conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        self.addCleanup(conn.close)
        return conn

    def _query(self, sql, params=()):
        conn = self._raw_conn()
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.close()

    def _query_one(self, sql, params=()):
        rows = self._query(sql, params)
        return rows[0] if rows else None

    def _make_expired(self, extra_seconds: float = -10.0):
        """把任务当前轮次回拨为已过期，模拟时钟走到截止之后。"""
        past = time.time() + extra_seconds
        conn = self._raw_conn()
        try:
            with conn:
                conn.execute("UPDATE tasks SET lease_until=?", (past,))
                conn.execute("UPDATE lease_terms SET lease_until=?", (past,))
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # 场景一：甲续约写入成功但没收到回包，超期清理 + 乙接领随后到达
    # ------------------------------------------------------------------
    def test_renew_replay_after_release_and_reclaim_keeps_both_terms_intact(self):
        # 甲领取第一轮
        first = claim_task(ClaimRequest(worker="甲"))
        token_a = first["token"]
        self.assertEqual(first["term_no"], 1)
        original_until = first["lease_until"]

        # 甲在截止前发出续约（显式 request_id，回包丢失后用同一请求恢复）
        renew_req = LeaseRenewRequest(token=token_a, duration_minutes=30, request_id="renew-1")
        renew_resp = renew_lease(renew_req)
        renewed_until = renew_resp["lease_until"]
        self.assertGreater(renewed_until, original_until)
        self.assertFalse(renew_resp["replayed"])

        # 时间走到（续约后的）截止之后，超期清理
        with patch("app.dispatch_business.time.time", return_value=renewed_until + 5):
            released = auto_release_expired()
        self.assertEqual(released["released_count"], 1)

        # 乙接领，开启第二轮
        second = claim_task(ClaimRequest(worker="乙"))
        token_b = second["token"]
        self.assertEqual(second["term_no"], 2)
        self.assertNotEqual(token_b, token_a)
        # 乙的轮次是完整的新租期，没有继承甲的时间
        self.assertAlmostEqual(second["lease_until"] - time.time(), 3600, delta=2)

        # 甲用同一续约请求恢复：能查到原来确实已延长
        replay = renew_lease(renew_req)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["term_no"], 1)
        self.assertEqual(replay["lease_until"], renewed_until)
        # 但不再增加一轮时长：回读的就是首次续约写入的到期时刻
        self.assertEqual(replay["lease_until"], renewed_until)
        self.assertEqual(
            replay["lease_until_readable"],
            dbiz.datetime.fromtimestamp(renewed_until).isoformat(),
        )
        # 乙已取得的有效轮次未被清掉、未被改动
        task = self._query_one(
            "SELECT * FROM tasks WHERE task_id=?", (self.task_id,),
        )
        self.assertEqual(task["token"], token_b)
        self.assertEqual(task["status"], "claimed")
        terms = self._query(
            "SELECT term_no, released_at, release_reason, renew_until FROM lease_terms "
            "WHERE task_id=? ORDER BY term_no", (task["id"],),
        )
        self.assertEqual(len(terms), 2)
        self.assertIsNotNone(terms[0]["released_at"])
        self.assertEqual(terms[0]["release_reason"], "expired")
        self.assertEqual(terms[0]["renew_until"], renewed_until)
        self.assertIsNone(terms[1]["released_at"])
        self.assertIsNone(terms[1]["renew_until"])

        # 即使再重放一次，结果仍然稳定、乙的有效期不动
        before = self._query_one(
            "SELECT lease_until FROM tasks WHERE token=?", (token_b,),
        )["lease_until"]
        replay_again = renew_lease(renew_req)
        self.assertEqual(replay_again["lease_until"], renewed_until)
        after = self._query_one(
            "SELECT lease_until FROM tasks WHERE token=?", (token_b,),
        )["lease_until"]
        self.assertEqual(before, after)

        # 没有显式 request_id 时，相同令牌+时长的重试同样幂等
        derived_req = LeaseRenewRequest(token=token_b, duration_minutes=15)
        first_derived = renew_lease(derived_req)
        second_derived = renew_lease(LeaseRenewRequest(token=token_b, duration_minutes=15))
        self.assertEqual(first_derived["lease_until"], second_derived["lease_until"])
        self.assertTrue(second_derived["replayed"])
        # 不同时长是另一笔续约，可以再延一次
        other = renew_lease(LeaseRenewRequest(token=token_b, duration_minutes=20))
        self.assertFalse(other["replayed"])
        self.assertGreater(other["lease_until"], second_derived["lease_until"])

    # ------------------------------------------------------------------
    # 场景二：甲的完成回执在有效期内已被接收，乙重开时尚未看到确认
    # ------------------------------------------------------------------
    def test_completed_receipt_is_evidence_only_and_cannot_touch_new_term(self):
        first = claim_task(ClaimRequest(worker="甲"))
        token_a = first["token"]

        # 甲在有效期内办结，回执已被接收
        ack = acknowledge_task(AckRequest(token=token_a, result="完成", summary="甲已办完"))
        self.assertEqual(ack["status"], "completed")
        self.assertEqual(ack["term_no"], 1)

        # 用原受理令牌查验：甲确实已经办成
        receipt = inspect_lease_receipt(token=token_a)
        self.assertEqual(receipt["term_state"], "completed")
        self.assertIsNotNone(receipt["completed_at"])
        self.assertFalse(receipt["token_active"])
        self.assertFalse(receipt["can_work_now"])

        # 乙重开（已完成任务不会再被领取，另派一条同类任务模拟新一轮办理）
        create_dispatch(DispatchRequest(
            task_type="监察任务", task_ref="HANDOFF-2", message="乙的新任务", priority=1,
        ))
        second = claim_task(ClaimRequest(worker="乙"))
        token_b = second["token"]
        self.assertEqual(second["term_no"], 1)

        # 甲手里的旧回执不能对乙的轮次做确认
        with self.assertRaises(HTTPException) as error:
            acknowledge_task(AckRequest(token=token_a, result="完成"))
        self.assertEqual(error.exception.status_code, 404)

        # 查验乙当前是否确有资格开工
        b_receipt = inspect_lease_receipt(token=token_b)
        self.assertTrue(b_receipt["can_work_now"])
        self.assertEqual(b_receipt["term_state"], "active")
        self.assertEqual(b_receipt["current_worker"], "乙")

        # 乙自己正常办结
        b_ack = acknowledge_task(AckRequest(token=token_b, result="完成"))
        self.assertEqual(b_ack["status"], "completed")
        b_after = inspect_lease_receipt(token=token_b)
        self.assertEqual(b_after["term_state"], "completed")

    def test_expired_receipt_cannot_ack_and_reclaim_starts_fresh_term(self):
        first = claim_task(ClaimRequest(worker="甲"))
        token_a = first["token"]

        # 甲没续约，轮次超期
        self._make_expired()
        with self.assertRaises(HTTPException) as error:
            acknowledge_task(AckRequest(token=token_a))
        self.assertEqual(error.exception.status_code, 409)

        # 旧令牌也无法再续约
        with self.assertRaises(HTTPException) as error:
            renew_lease(LeaseRenewRequest(token=token_a, duration_minutes=30))
        self.assertEqual(error.exception.status_code, 409)

        # 清理后乙接领
        auto_release_expired()
        second = claim_task(ClaimRequest(worker="乙"))
        self.assertEqual(second["term_no"], 2)

        # 甲的旧令牌只查得到“已释放”的历史证据，无开工资格
        old = inspect_lease_receipt(token=token_a)
        self.assertEqual(old["term_state"], "released")
        self.assertFalse(old["can_work_now"])
        self.assertEqual(old["current_worker"], "乙")

    # ------------------------------------------------------------------
    # 场景三：重启后审计能对上实际生效的轮次和时刻
    # ------------------------------------------------------------------
    def test_audit_history_replays_effective_terms_after_restart(self):
        first = claim_task(ClaimRequest(worker="甲"))
        token_a = first["token"]
        renew_lease(LeaseRenewRequest(token=token_a, duration_minutes=30, request_id="r1"))

        self._make_expired()
        auto_release_expired()
        second = claim_task(ClaimRequest(worker="乙"))
        token_b = second["token"]
        acknowledge_task(AckRequest(token=token_b, result="完成"))

        # 重新打开数据库连接，模拟服务重启后的只读审计
        fresh = lease_history(self.task_id)
        self.assertEqual(fresh["status"], "completed")
        self.assertEqual(len(fresh["terms"]), 2)
        term_one, term_two = fresh["terms"]
        self.assertEqual(term_one["worker"], "甲")
        self.assertEqual(term_one["state"], "released")
        self.assertIsNotNone(term_one["renewed_at"])
        self.assertIsNotNone(term_one["released_at"])
        self.assertEqual(term_two["worker"], "乙")
        self.assertEqual(term_two["state"], "completed")
        self.assertIsNotNone(term_two["completed_at"])

        event_types = [event["event_type"] for event in fresh["events"]]
        self.assertEqual(
            event_types,
            ["claim", "renew", "release", "claim", "ack"],
        )
        # 事件时刻非递减，可还原真实先后顺序
        moments = [event["event_at"] for event in fresh["events"]]
        self.assertEqual(moments, sorted(moments))
        # 续约事件带着幂等键，审计能对上“同一请求只办一次”
        renew_event = next(e for e in fresh["events"] if e["event_type"] == "renew")
        self.assertEqual(renew_event["request_key"], "r1")

    def test_renew_replay_unknown_token_keeps_original_404(self):
        with self.assertRaises(HTTPException) as error:
            renew_lease(LeaseRenewRequest(token="nope", request_id="x"))
        self.assertEqual(error.exception.status_code, 404)

    def test_ack_unknown_token_keeps_original_404(self):
        with self.assertRaises(HTTPException) as error:
            acknowledge_task(AckRequest(token="nope"))
        self.assertEqual(error.exception.status_code, 404)

    def test_claim_conflict_when_nothing_available(self):
        claim_task(ClaimRequest(worker="独占者"))
        with self.assertRaises(HTTPException) as error:
            claim_task(ClaimRequest(worker="后来者"))
        self.assertEqual(error.exception.status_code, 409)

    def test_backfill_terms_for_legacy_claimed_task(self):
        # 模拟升级前的库：tasks 里有 claimed 记录但 lease_terms 无对应轮次
        conn = self._raw_conn()
        try:
            now = time.time()
            with conn:
                conn.execute(
                    "INSERT INTO tasks(task_id,task_type,task_ref,message,status,worker,token,"
                    "lease_until,created_at,dispatched_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    ("TASK-LEGACY-1", "监察任务", "LEGACY", "旧库任务", "claimed",
                     "老持有人", "legacy-token", now + 600, now, now),
                )
        finally:
            conn.close()
        # 任意一次事务都会补建第一轮
        claim_task(ClaimRequest(worker="巡检者"))
        history = lease_history("TASK-LEGACY-1")
        self.assertEqual(len(history["terms"]), 1)
        self.assertEqual(history["terms"][0]["token"], "legacy-token")
        self.assertEqual(history["terms"][0]["state"], "active")


if __name__ == "__main__":
    unittest.main()

"""真实派发业务工作流：异步任务入队、租约领取、回执确认、路由匹配。

同一轮办理（领取/续约/清理/回执）在一个事务内使用同一个时点 ``now`` 与同一套
持有人判断：

* ``lease_terms`` 按轮次（term_no）记录每次持有的领取、续约、释放、完成时刻，
  重启后仍可对账实际生效的轮次；
* ``lease_events`` 是只追加的事件流，供审计核对每个动作发生的时点与操作端；
* 续约携带幂等键（``request_id``，缺省由令牌与续约时长派生），同一续约请求
  重放只回读首次结果，不会再次延长，也不会触碰后续持有人已经取得的轮次；
* 旧令牌、旧回执只能查验历史，不能据此修改当前轮次。
"""
from __future__ import annotations

from datetime import datetime
from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/business", tags=["业务工作流"])

# 正常租期：领取后固定 60 分钟。
LEASE_TTL_SECONDS = 3600


class DispatchRequest(BaseModel):
    task_type: str = Field(min_length=1, description="任务类型：故障报修/困人救援/维保计划/监察任务")
    task_ref: str = Field(min_length=1, description="关联任务编号")
    message: str = Field(min_length=1, max_length=2000, description="派发消息内容")
    priority: int = Field(default=1, ge=1, le=5, description="优先级1-5")


class ClaimRequest(BaseModel):
    worker: str = Field(min_length=1, max_length=100, description="领取端名称")
    worker_id: str = Field(default="", description="领取端标识")


class AckRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    result: str = Field(default="完成", description="回执结果")
    summary: str = Field(default="", description="完成摘要")


class LeaseRenewRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    duration_minutes: int = Field(default=30, ge=5, le=480, description="续约时长(分钟)")
    request_id: str = Field(default="", max_length=100, description="续约请求幂等编号，重传同一请求时保持不变")


@contextmanager
def dispatch_db():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY,
                task_id TEXT UNIQUE NOT NULL,
                task_type TEXT NOT NULL,
                task_ref TEXT NOT NULL,
                message TEXT NOT NULL,
                priority INTEGER DEFAULT 1,
                target_endpoint TEXT,
                status TEXT DEFAULT 'pending',
                worker TEXT,
                token TEXT,
                lease_until REAL,
                result TEXT,
                summary TEXT,
                created_at REAL,
                dispatched_at REAL,
                completed_at REAL
            )""")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS route_rules ("
                "id INTEGER PRIMARY KEY,"
                "message_type TEXT NOT NULL,"
                "endpoint_name TEXT NOT NULL,"
                "priority INTEGER DEFAULT 1,"
                "enabled INTEGER DEFAULT 1,"
                "UNIQUE(message_type, endpoint_name)"
                ")"
            )
            # 租约轮次：一行对应一次有效持有（领取 -> 续约/释放/完成）。
            conn.execute("""CREATE TABLE IF NOT EXISTS lease_terms (
                id INTEGER PRIMARY KEY,
                task_id INTEGER NOT NULL,
                term_no INTEGER NOT NULL,
                worker TEXT NOT NULL,
                token TEXT NOT NULL,
                granted_at REAL NOT NULL,
                lease_until REAL NOT NULL,
                renewed_at REAL,
                renew_until REAL,
                renew_request TEXT,
                released_at REAL,
                release_reason TEXT,
                completed_at REAL,
                UNIQUE(task_id, term_no)
            )""")
            # 只追加的租约事件流：审计据此还原实际生效的轮次和时刻。
            conn.execute("""CREATE TABLE IF NOT EXISTS lease_events (
                id INTEGER PRIMARY KEY,
                task_row_id INTEGER NOT NULL,
                task_id TEXT NOT NULL,
                event_at REAL NOT NULL,
                event_type TEXT NOT NULL,
                worker TEXT,
                token TEXT,
                term_no INTEGER,
                request_key TEXT,
                detail TEXT
            )""")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_lease_terms_token ON lease_terms(token)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_lease_terms_request ON lease_terms(renew_request)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_lease_events_task ON lease_events(task_row_id, id)"
            )
            _backfill_lease_terms(conn)
            # 回填可能开启了隐式事务，先落账再显式加写锁，保证后续读写共用一个时点。
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _backfill_lease_terms(conn) -> None:
    """为升级前已处于 claimed 的任务补登第一轮租约，保证轮次账连续。"""
    rows = conn.execute(
        "SELECT t.id, t.task_id, t.worker, t.token, t.dispatched_at, t.lease_until "
        "FROM tasks t WHERE t.status='claimed' AND t.token IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM lease_terms lt WHERE lt.task_id=t.id)"
    ).fetchall()
    for row in rows:
        granted_at = row["dispatched_at"] if row["dispatched_at"] is not None else row["lease_until"] - LEASE_TTL_SECONDS
        conn.execute(
            "INSERT INTO lease_terms(task_id,term_no,worker,token,granted_at,lease_until) "
            "VALUES (?,?,?,?,?,?)",
            (row["id"], 1, row["worker"] or "", row["token"], granted_at, row["lease_until"]),
        )


def _next_term_no(conn, task_row_id: int) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(term_no),0)+1 AS next_no FROM lease_terms WHERE task_id=?",
        (task_row_id,),
    ).fetchone()
    return int(row["next_no"])


def _log_event(conn, task_row_id: int, task_id: str, event_type: str, now: float,
               worker: str | None = None, token: str | None = None,
               term_no: int | None = None, request_key: str | None = None,
               detail: str | None = None) -> None:
    conn.execute(
        "INSERT INTO lease_events(task_row_id,task_id,event_at,event_type,worker,token,"
        "term_no,request_key,detail) VALUES (?,?,?,?,?,?,?,?,?)",
        (task_row_id, task_id, now, event_type, worker, token, term_no, request_key, detail),
    )


def _close_open_terms(conn, task_row_id: int, now: float, reason: str) -> None:
    """把该任务尚未了结的轮次标记为已释放，返回受影响的轮次号用于事件留痕。"""
    open_terms = conn.execute(
        "SELECT term_no, worker, token FROM lease_terms "
        "WHERE task_id=? AND released_at IS NULL AND completed_at IS NULL ORDER BY term_no",
        (task_row_id,),
    ).fetchall()
    conn.execute(
        "UPDATE lease_terms SET released_at=?, release_reason=? "
        "WHERE task_id=? AND released_at IS NULL AND completed_at IS NULL",
        (now, reason, task_row_id),
    )
    return open_terms


def _active_term(conn, task_row_id: int):
    return conn.execute(
        "SELECT * FROM lease_terms WHERE task_id=? "
        "AND released_at IS NULL AND completed_at IS NULL ORDER BY term_no DESC LIMIT 1",
        (task_row_id,),
    ).fetchone()


def _renew_request_key(req: LeaseRenewRequest) -> str:
    # 显式幂等号优先；缺省时用令牌+时长派生，使完全相同的重试请求天然幂等。
    return req.request_id.strip() or f"auto:{req.token}:{req.duration_minutes}"


def _renew_payload(task_code: str, term, replayed: bool, current: sqlite3.Row | None) -> dict[str, Any]:
    effective_until = term["renew_until"] if term["renew_until"] is not None else term["lease_until"]
    # 该续约是否仍体现在任务当前的有效期上（轮次未被释放、且未被后续轮次取代）。
    still_effective = (
        current is not None
        and current["token"] == term["token"]
        and (current["lease_until"] or 0) == effective_until
    )
    return {
        "ok": True,
        "task_id": task_code,
        "term_no": term["term_no"],
        "lease_until": effective_until,
        "lease_until_readable": datetime.fromtimestamp(effective_until).isoformat(),
        "replayed": replayed,
        "still_effective": still_effective,
    }


def _resolve_endpoint(message_type: str, conn) -> str | None:
    """根据消息类型自动匹配目标端"""
    row = conn.execute(
        "SELECT endpoint_name FROM route_rules WHERE message_type=? AND enabled=1 "
        "ORDER BY priority LIMIT 1",
        (message_type,),
    ).fetchone()
    return row["endpoint_name"] if row else None


@router.post("/dispatch")
def create_dispatch(req: DispatchRequest):
    """创建派发任务：根据消息类型自动匹配目标端并入队"""
    with dispatch_db() as conn:
        task_id = f"TASK-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:6]}"
        target = _resolve_endpoint(req.task_type, conn)
        now = time.time()
        conn.execute(
            "INSERT INTO tasks(task_id,task_type,task_ref,message,priority,target_endpoint,"
            "status,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (task_id, req.task_type, req.task_ref, req.message, req.priority,
             target, "pending", now),
        )
        return {
            "ok": True,
            "task_id": task_id,
            "target_endpoint": target or "待路由",
            "status": "pending",
            "message": f"任务{task_id}已入队",
        }


@router.post("/claim")
def claim_task(req: ClaimRequest):
    """领取任务：分配租约令牌，设置60分钟默认有效期"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id,task_id,task_type,message FROM tasks "
            "WHERE status='pending' OR (status='claimed' AND lease_until<=?) "
            "ORDER BY priority DESC, created_at LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, detail="暂无可领取的任务")
        token = uuid4().hex
        lease_until = now + LEASE_TTL_SECONDS  # 60 minutes
        worker = req.worker or req.worker_id
        # 同一时点收尾上一轮过期持有，再开启新一轮，避免两轮并存。
        stale_terms = _close_open_terms(conn, row["id"], now, "expired-reclaim")
        term_no = _next_term_no(conn, row["id"])
        conn.execute(
            "UPDATE tasks SET status='claimed',worker=?,token=?,lease_until=?,"
            "dispatched_at=? WHERE id=?",
            (worker, token, lease_until, now, row["id"]),
        )
        conn.execute(
            "INSERT INTO lease_terms(task_id,term_no,worker,token,granted_at,lease_until) "
            "VALUES (?,?,?,?,?,?)",
            (row["id"], term_no, worker, token, now, lease_until),
        )
        for stale in stale_terms:
            _log_event(conn, row["id"], row["task_id"], "expire", now,
                       worker=stale["worker"], token=stale["token"],
                       term_no=stale["term_no"], detail="接领前发现旧轮次已过期")
        _log_event(conn, row["id"], row["task_id"], "claim", now,
                   worker=worker, token=token, term_no=term_no)
        return {
            "ok": True,
            "task_id": row["task_id"],
            "task_type": row["task_type"],
            "token": token,
            "term_no": term_no,
            "lease_until": lease_until,
            "lease_until_readable": datetime.fromtimestamp(lease_until).isoformat(),
        }


@router.post("/ack")
def acknowledge_task(req: AckRequest):
    """回执确认：验证租约令牌，记录完成时间和结果"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND status='claimed'", (req.token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, detail="租约无效或任务不存在")
        if row["lease_until"] < now:
            raise HTTPException(409, detail="租约已过期，请重新领取")
        term = _active_term(conn, row["id"])
        # 只有当前活跃轮次的持有人才能办结；旧令牌查得到历史也改不动现状。
        if term is None or term["token"] != req.token:
            raise HTTPException(409, detail="租约已失效，重新领取后确认")
        conn.execute(
            "UPDATE tasks SET status='completed',result=?,summary=?,completed_at=? "
            "WHERE id=?",
            (req.result, req.summary, now, row["id"]),
        )
        conn.execute(
            "UPDATE lease_terms SET completed_at=? WHERE id=?", (now, term["id"])
        )
        _log_event(conn, row["id"], row["task_id"], "ack", now,
                   worker=row["worker"], token=req.token, term_no=term["term_no"],
                   detail=req.result)
        return {
            "ok": True,
            "task_id": row["task_id"],
            "status": "completed",
            "term_no": term["term_no"],
            "dispatch_to_complete_hours": round(
                (now - row["created_at"]) / 3600, 2
            ),
        }


@router.post("/renew-lease")
def renew_lease(req: LeaseRenewRequest):
    """续约：延长当前持有人租约令牌的有效期。

    同一续约请求（相同 ``request_id``，或相同令牌+时长的重试）只生效一次：
    重放时回读首次续约结果，不再增加一轮时长；若轮次已被释放并由他人接领，
    仅回读原轮次的历史记录，不会修改新持有人的有效期。
    """
    with dispatch_db() as conn:
        now = time.time()
        request_key = _renew_request_key(req)

        # 1) 幂等重放优先：即使令牌已经易主，也能查回这一请求当初的办理结果。
        existing = conn.execute(
            "SELECT lt.*, t.task_id AS task_code FROM lease_terms lt "
            "JOIN tasks t ON t.id=lt.task_id "
            "WHERE lt.renew_request=? AND lt.token=? ORDER BY lt.term_no LIMIT 1",
            (request_key, req.token),
        ).fetchone()
        if existing is not None:
            current = conn.execute(
                "SELECT token, lease_until FROM tasks WHERE id=?",
                (existing["task_id"],),
            ).fetchone()
            _log_event(conn, existing["task_id"], existing["task_code"], "renew-replay", now,
                       worker=existing["worker"], token=req.token,
                       term_no=existing["term_no"], request_key=request_key,
                       detail="同一续约请求重放，回读原结果")
            return _renew_payload(existing["task_code"], existing, True, current)

        # 2) 常规办理：令牌必须仍是当前任务的有效持有人。
        row = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND status='claimed'", (req.token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, detail="租约不存在")
        term = _active_term(conn, row["id"])
        if term is None or term["token"] != req.token:
            raise HTTPException(409, detail="租约已失效，无法续约")
        # 3) 同一时点判断有效期：过期轮次不得续约。
        if row["lease_until"] <= now:
            raise HTTPException(409, detail="租约已过期，无法续约")

        new_lease = max(now, row["lease_until"]) + req.duration_minutes * 60
        conn.execute("UPDATE tasks SET lease_until=? WHERE id=?", (new_lease, row["id"]))
        conn.execute(
            "UPDATE lease_terms SET renewed_at=?, renew_until=?, renew_request=? WHERE id=?",
            (now, new_lease, request_key, term["id"]),
        )
        _log_event(conn, row["id"], row["task_id"], "renew", now,
                   worker=row["worker"], token=req.token, term_no=term["term_no"],
                   request_key=request_key,
                   detail=f"续约{req.duration_minutes}分钟")
        refreshed = conn.execute(
            "SELECT * FROM lease_terms WHERE id=?", (term["id"],)
        ).fetchone()
        return _renew_payload(row["task_id"], refreshed, False, row)


@router.post("/auto-release-expired")
def auto_release_expired():
    """自动释放过期租约：将超时未完成的claimed任务重置为pending"""
    with dispatch_db() as conn:
        now = time.time()
        # 选与写共用同一时点，保证释放的恰是该时点已过期、且仍由原持有人持有的轮次。
        expired = conn.execute(
            "SELECT id,task_id,worker,token,lease_until FROM tasks "
            "WHERE status='claimed' AND lease_until<=?",
            (now,),
        ).fetchall()
        count = 0
        for row in expired:
            term = _active_term(conn, row["id"])
            conn.execute(
                "UPDATE tasks SET status='pending',worker=NULL,token=NULL,"
                "lease_until=NULL,dispatched_at=NULL WHERE id=?",
                (row["id"],),
            )
            if term is not None:
                conn.execute(
                    "UPDATE lease_terms SET released_at=?, release_reason='expired' "
                    "WHERE id=?",
                    (now, term["id"]),
                )
            _log_event(conn, row["id"], row["task_id"], "release", now,
                       worker=row["worker"], token=row["token"],
                       term_no=term["term_no"] if term is not None else None,
                       detail="超期未办结，租约释放")
            count += 1
        return {"ok": True, "released_count": count, "message": f"已释放{count}条过期租约"}


@router.get("/lease-history/{task_id}")
def lease_history(task_id: str):
    """租约轮次审计：按轮次还原领取、续约、释放、回执的实际生效时刻（只读）。"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            raise HTTPException(404, detail=f"任务{task_id}不存在")
        terms = conn.execute(
            "SELECT * FROM lease_terms WHERE task_id=? ORDER BY term_no", (row["id"],)
        ).fetchall()
        events = conn.execute(
            "SELECT event_at,event_type,worker,token,term_no,request_key,detail "
            "FROM lease_events WHERE task_row_id=? ORDER BY id", (row["id"],)
        ).fetchall()
        term_views = []
        for term in terms:
            if term["completed_at"] is not None:
                term_state = "completed"
            elif term["released_at"] is not None:
                term_state = "released"
            else:
                term_state = "active"
            term_views.append({
                "term_no": term["term_no"],
                "state": term_state,
                "worker": term["worker"],
                "token": term["token"],
                "granted_at": term["granted_at"],
                "granted_at_readable": datetime.fromtimestamp(term["granted_at"]).isoformat(),
                "lease_until": term["lease_until"],
                "renewed_at": term["renewed_at"],
                "renew_until": term["renew_until"],
                "released_at": term["released_at"],
                "release_reason": term["release_reason"],
                "completed_at": term["completed_at"],
            })
        lease_valid = (
            row["status"] == "claimed"
            and row["lease_until"] is not None
            and row["lease_until"] > now
        )
        return {
            "task_id": row["task_id"],
            "task_ref": row["task_ref"],
            "status": row["status"],
            "current_worker": row["worker"],
            "current_token": row["token"],
            "lease_valid": lease_valid,
            "checked_at": now,
            "terms": term_views,
            "events": [dict(event) for event in events],
        }


@router.get("/lease-receipt")
def inspect_lease_receipt(token: str = Query(description="待查验的租约令牌或旧回执令牌")):
    """凭原令牌查验来龙去脉（只读）：本人是否办成、凭证是否只剩历史效力、当前谁有资格开工。"""
    with dispatch_db() as conn:
        now = time.time()
        term = conn.execute(
            "SELECT lt.*, t.task_id AS task_code FROM lease_terms lt "
            "JOIN tasks t ON t.id=lt.task_id WHERE lt.token=? "
            "ORDER BY lt.term_no DESC LIMIT 1",
            (token,),
        ).fetchone()
        if term is None:
            raise HTTPException(404, detail="找不到该租约凭证")
        task = conn.execute("SELECT * FROM tasks WHERE id=?", (term["task_id"],)).fetchone()
        if term["completed_at"] is not None:
            term_state = "completed"
        elif term["released_at"] is not None:
            term_state = "released"
        else:
            term_state = "active"
        token_is_current = task["token"] == token and task["status"] == "claimed"
        can_work_now = token_is_current and (task["lease_until"] or 0) > now
        return {
            "task_id": term["task_code"],
            "term_no": term["term_no"],
            "worker": term["worker"],
            "term_state": term_state,
            "completed_at": term["completed_at"],
            "released_at": term["released_at"],
            "token_active": token_is_current,
            "can_work_now": can_work_now,
            "current_worker": task["worker"],
            "current_status": task["status"],
            "checked_at": now,
        }


@router.get("/tasks")
def list_tasks(
    status: str | None = Query(None),
    task_type: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
):
    """列出业务任务列表"""
    with dispatch_db() as conn:
        query = "SELECT * FROM tasks WHERE 1=1"
        params: list[Any] = []
        if status:
            query += " AND status=?"
            params.append(status)
        if task_type:
            query += " AND task_type=?"
            params.append(task_type)
        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]


@router.post("/route-rules")
def add_route_rule(
    message_type: str = Query(description="消息类型"),
    endpoint_name: str = Query(description="目标端名称"),
    priority: int = Query(1),
):
    """注册路由规则：消息类型到目标端的映射"""
    with dispatch_db() as conn:
        try:
            conn.execute(
                "INSERT INTO route_rules(message_type,endpoint_name,priority) VALUES (?,?,?)",
                (message_type, endpoint_name, priority),
            )
            return {"ok": True, "message": f"路由规则已注册：{message_type} -> {endpoint_name}"}
        except sqlite3.IntegrityError:
            raise HTTPException(409, detail="该路由规则已存在")


@router.get("/route-rules")
def list_route_rules():
    """列出所有路由规则"""
    with dispatch_db() as conn:
        rows = conn.execute(
            "SELECT * FROM route_rules ORDER BY message_type,priority"
        ).fetchall()
        return [dict(row) for row in rows]


@router.get("/rescue-time-calc/{rescue_id}")
def calculate_rescue_time(rescue_id: int):
    """计算困人救援时间差：响应时间和解救耗时"""
    from app.store import store

    row = store.find("rescue", rescue_id)
    if not row:
        raise HTTPException(404, detail=f"救援记录{rescue_id}不存在")

    trapped_time = row.get("困人时间", "")
    arrive_time = row.get("到达时间", "")
    rescue_time = row.get("解救时间", "")

    result = {"rescue_id": rescue_id}
    try:
        if trapped_time and arrive_time:
            t1 = datetime.strptime(trapped_time, "%Y-%m-%d %H:%M")
            t2 = datetime.strptime(arrive_time, "%Y-%m-%d %H:%M")
            result["response_minutes"] = (t2 - t1).total_seconds() / 60
            result["response_readable"] = f"{int(result['response_minutes'])}分钟"
        if arrive_time and rescue_time:
            t2 = datetime.strptime(arrive_time, "%Y-%m-%d %H:%M")
            t3 = datetime.strptime(rescue_time, "%Y-%m-%d %H:%M")
            result["rescue_minutes"] = (t3 - t2).total_seconds() / 60
            result["rescue_readable"] = f"{int(result['rescue_minutes'])}分钟"
        if trapped_time and rescue_time:
            t1 = datetime.strptime(trapped_time, "%Y-%m-%d %H:%M")
            t3 = datetime.strptime(rescue_time, "%Y-%m-%d %H:%M")
            result["total_minutes"] = (t3 - t1).total_seconds() / 60
            result["total_readable"] = f"{int(result['total_minutes'])}分钟"
    except ValueError:
        result["error"] = "时间格式解析失败，请使用 YYYY-MM-DD HH:MM 格式"
    return result


@router.get("/reg-code-validate")
def validate_reg_code(code: str = Query(description="注册代码")):
    """验证电梯注册代码格式 TJ-XXXXX"""
    import re
    pattern = r'^TJ-\d{7,8}$'
    is_valid = bool(re.match(pattern, code))
    return {
        "reg_code": code,
        "valid": is_valid,
        "format": "TJ-XXXXXXX (TJ-后7-8位数字)",
        "message": "格式正确" if is_valid else "格式应为 TJ-加7-8位数字，如 TJ-20230001",
    }


@router.get("/next-annual-date")
def calc_next_annual_date(last_date: str = Query(description="上次年检日期 YYYY-MM-DD")):
    """根据年检日期自动计算下次年检（一年后）"""
    try:
        dt = datetime.strptime(last_date, "%Y-%m-%d")
        next_date = dt.replace(year=dt.year + 1)
        days_left = (next_date - datetime.now()).days
        return {
            "last_annual": last_date,
            "next_annual": next_date.strftime("%Y-%m-%d"),
            "days_remaining": days_left,
            "overdue": days_left < 0,
            "warning": "已过期，请尽快安排年检" if days_left < 0 else
                       f"还有{days_left}天到期" if days_left <= 30 else "",
        }
    except ValueError:
        raise HTTPException(400, detail="日期格式错误，请使用 YYYY-MM-DD")


@router.get("/fault-rate/{elevator_code}")
def calc_fault_rate(elevator_code: str):
    """计算电梯故障率：故障次数/运行次数"""
    from app.store import store

    runtime_rows = [
        r for r in store.rows("runtime") if r.get("电梯编号") == elevator_code
    ]
    if not runtime_rows:
        raise HTTPException(404, detail=f"未找到电梯{elevator_code}的运行数据")

    total_runs = 0
    total_faults = 0
    for row in runtime_rows:
        try:
            total_runs += int(row.get("运行次数", 0))
            total_faults += int(row.get("故障次数", 0))
        except (ValueError, TypeError):
            pass

    fault_rate = round((total_faults / total_runs) * 100, 4) if total_runs > 0 else 0
    return {
        "elevator_code": elevator_code,
        "total_runs": total_runs,
        "total_faults": total_faults,
        "fault_rate_percent": fault_rate,
        "severity": "严重" if fault_rate > 0.1 else "警告" if fault_rate > 0.05 else "正常",
    }

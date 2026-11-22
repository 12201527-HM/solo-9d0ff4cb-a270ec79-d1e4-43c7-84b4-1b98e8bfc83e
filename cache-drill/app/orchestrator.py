#!/usr/bin/env python3
"""演练编排器：确认缓存重启后，示例应用能否重新访问缓存。

演练流水线（每步可配置超时与重试次数）：
  1. health_pre   缓存健康探测（重启前）
  2. access_pre   应用访问缓存（重启前）
  3. restart      模拟重启缓存（回执超时则查缓存服务记录的本次结果）
  4. health_post  缓存健康探测（重启后）
  5. access_post  应用访问缓存（重启后）——只有它成功才判定“已恢复”

运行特性：
- 运行中可装配一次性故障：下一步失败 / 下一步回执延迟。
- 暂停后停止派发后续步骤与重试；恢复后从停处继续。
- 重启回执超时 -> 查询缓存服务记录的本次结果：
    已重启 -> 继续检查；结果未明 -> 显示“待确认”并停止推进。
- 值班员确认未重启 -> 按设置重试；确认已重启 -> 继续检查；
  确认未重启且无剩余重试 -> 演练失败。
- 状态持久化在 SQLite，刷新页面或重复点击不会重做已完成的动作。
- 每次尝试的“派发”和“结果”各用一个事务提交：步骤状态、尝试记录、
  日志与演练结论同时生效；派发事务提交成功后才向服务发请求。
- 拿到结果后若 SQLite 可读但暂时不可写，停在该步骤、页面提示结果未保存；
  写入恢复后补存原结果（不重发请求），保存成功后才按原规则推进。
- 重置成功后，旧轮在途或待写的结果按 generation 丢弃，不会污染新一轮。
仅使用标准库。
"""
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

CACHE_URL = os.environ.get("CACHE_URL", "http://127.0.0.1:9000").rstrip("/")
APP_URL = os.environ.get("APP_URL", "http://127.0.0.1:9001").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("DB_PATH", os.path.join(BASE_DIR, "..", "data", "drill.db"))
PAGE_PATH = os.path.join(BASE_DIR, "page.html")

STEP_DEFS = [
    ("health_pre", "缓存健康探测（重启前）"),
    ("access_pre", "应用访问缓存（重启前）"),
    ("restart", "模拟重启缓存"),
    ("health_post", "缓存健康探测（重启后）"),
    ("access_post", "应用访问缓存（重启后）"),
]
DEFAULT_CONFIG = {
    "health_pre": {"timeout": 3, "retries": 2},
    "access_pre": {"timeout": 3, "retries": 2},
    "restart": {"timeout": 5, "retries": 1},
    "health_post": {"timeout": 3, "retries": 2},
    "access_post": {"timeout": 3, "retries": 2},
}
# 重启回执超时后，向缓存服务查询“本次结果”的次数与间隔
RESULT_QUERY_TIMES = 3
RESULT_QUERY_INTERVAL = 0.8
# 结果写入失败后，补存重试间隔
SAVE_RETRY_INTERVAL = 0.5

SCHEMA = """
CREATE TABLE IF NOT EXISTS run (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  generation INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL,
  verdict TEXT,
  config_json TEXT NOT NULL,
  fail_next INTEGER NOT NULL DEFAULT 0,
  delay_next INTEGER NOT NULL DEFAULT 0,
  confirm_attempt TEXT,
  updated_at REAL
);
CREATE TABLE IF NOT EXISTS steps (
  step_id TEXT PRIMARY KEY,
  idx INTEGER NOT NULL,
  name TEXT NOT NULL,
  status TEXT NOT NULL,
  retries_used INTEGER NOT NULL DEFAULT 0,
  started_at REAL, finished_at REAL, detail TEXT
);
CREATE TABLE IF NOT EXISTS attempts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  step_id TEXT NOT NULL, attempt_no INTEGER NOT NULL,
  started_at REAL, finished_at REAL, result TEXT, detail TEXT
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL, kind TEXT NOT NULL, message TEXT NOT NULL
);
"""

_db_lock = threading.Lock()
# 已拿到、但尚未成功写入 SQLite 的结果（只保留当前一条，供页面提示）
_pending_lock = threading.Lock()
_pending_result = None


# ---------------------------------------------------------------- 存储层

def _connect():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


@contextmanager
def _db(write=False):
    """一个连接 = 一个事务；写事务使用 BEGIN IMMEDIATE，避免提交前被重置插入。"""
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield conn
        conn.commit()
    except BaseException:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _event(c, kind, message, ts=None):
    c.execute("INSERT INTO events(ts, kind, message) VALUES (?,?,?)",
              (ts if ts is not None else time.time(), kind, message))


def _run_from_row(row):
    run = dict(row)
    run["config"] = json.loads(run.pop("config_json"))
    run["fail_next"] = bool(run["fail_next"])
    run["delay_next"] = bool(run["delay_next"])
    return run


def init_db():
    with _db_lock:
        conn = _connect()
        try:
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT COUNT(*) AS n FROM run").fetchone()["n"] == 0:
                conn.execute(
                    "INSERT INTO run(id, generation, state, verdict, config_json, updated_at)"
                    " VALUES (1, 0, 'idle', NULL, ?, ?)",
                    (json.dumps(DEFAULT_CONFIG), time.time()))
            # 编排器若在中途重启，运行中的演练安全地转为“已暂停”，由值班员手动恢复
            conn.execute("UPDATE run SET state='paused' WHERE state='running'")
            # 中断的尝试标记为 interrupted，遗留“执行中”的步骤退回“待派发”，
            # 以便恢复后重新派发（不消耗重试次数）
            conn.execute("UPDATE attempts SET finished_at=?, result='interrupted',"
                         " detail='编排器重启，尝试中断' WHERE finished_at IS NULL",
                         (time.time(),))
            conn.execute("UPDATE steps SET status='pending' WHERE status='running'")
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()


def get_run():
    with _db_lock, _db() as c:
        row = c.execute("SELECT * FROM run WHERE id=1").fetchone()
    return _run_from_row(row)


def get_steps():
    with _db_lock, _db() as c:
        return [dict(r) for r in c.execute("SELECT * FROM steps ORDER BY idx")]


def full_state():
    """全量状态；待写结果只覆盖在视图上，不改写（此时 SQLite 本来就写不了）。"""
    with _db_lock, _db() as c:
        run_row = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        steps = [dict(r) for r in c.execute("SELECT * FROM steps ORDER BY idx")]
        attempts = [dict(r) for r in c.execute("SELECT * FROM attempts ORDER BY id")]
        events = [dict(r) for r in c.execute("SELECT * FROM events ORDER BY id")]
    run = _run_from_row(run_row)
    with _pending_lock:
        pending = dict(_pending_result) if _pending_result else None
    if pending and pending["generation"] != run["generation"]:
        pending = None  # 重置已生效，旧轮待写结果不再展示
    pending_view = None
    if pending:
        note = ("结果未保存（SQLite 暂不可写）：" + pending["detail"] +
                "；写入恢复后自动补存，不会重发请求")
        for s in steps:
            if s["step_id"] == pending["step_id"]:
                s["status"] = "unsaved"
                s["detail"] = note
        pending_view = {"step_id": pending["step_id"], "result": pending["result"],
                        "detail": pending["detail"], "since": pending["since"],
                        "attempt_id": pending["attempt_id"]}
    run["save_blocked"] = bool(pending_view)
    return {"run": run, "steps": steps, "attempts": attempts, "events": events,
            "pending_save": pending_view, "server_time": time.time()}


# ---------------------------------------------------------------- 步骤执行

class StepTimeout(Exception):
    pass


def http_json(method, url, body=None, timeout=5.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode() or "{}")
        except Exception:
            return e.code, {}
    except urllib.error.URLError as e:
        reason = getattr(e, "reason", e)
        if isinstance(reason, TimeoutError) or "timed out" in str(reason):
            raise StepTimeout(str(reason))
        raise RuntimeError(f"连接失败: {reason}")
    except TimeoutError as e:
        raise StepTimeout(str(e))


def query_restart_result(attempt_id):
    """回执超时后，查询缓存服务记录的本次重启结果。"""
    last = "unknown"
    for i in range(RESULT_QUERY_TIMES):
        if i:
            time.sleep(RESULT_QUERY_INTERVAL)
        try:
            _, body = http_json("GET", f"{CACHE_URL}/restart_result/{attempt_id}", timeout=2)
            last = body.get("status", "unknown")
        except Exception as e:
            last = f"查询失败: {e}"
        if last == "restarted":
            return "restarted", last
    return "unclear", last


def perform_step(step_id, cfg, fail, delay, attempt_id):
    """执行一次尝试，返回 (result, detail)。result: success|failure|unclear"""
    timeout = float(cfg["timeout"])
    suffix = "?fail=1" if fail else ""
    try:
        if step_id in ("health_pre", "health_post"):
            status, body = http_json("GET", f"{CACHE_URL}/health{suffix}", timeout=timeout)
            if status == 200:
                return "success", f"缓存健康（键数 {body.get('keys', '?')}）"
            return "failure", f"健康探测返回 HTTP {status}"
        if step_id in ("access_pre", "access_post"):
            status, body = http_json("GET", f"{APP_URL}/access{suffix}", timeout=timeout)
            if status == 200:
                return "success", "应用写读缓存回环成功"
            return "failure", f"应用访问返回 HTTP {status}（{body.get('status', '?')}）"
        if step_id == "restart":
            payload = {"attempt_id": attempt_id}
            if fail:
                payload["fail"] = 1
            if delay:
                payload["delay_ms"] = int(timeout * 1000) + 3000
            status, body = http_json("POST", f"{CACHE_URL}/restart", body=payload,
                                     timeout=timeout)
            if status == 200:
                return "success", "重启回执正常"
            return "failure", f"重启接口返回 HTTP {status}"
    except StepTimeout:
        if step_id == "restart":
            verdict, last = query_restart_result(attempt_id)
            if verdict == "restarted":
                return "success", f"回执超时（>{timeout}s），但缓存服务记录本次已重启"
            return "unclear", f"回执超时（>{timeout}s），缓存服务本次结果未明（{last}）"
        return "failure", f"超时（>{timeout}s）"
    except Exception as e:
        return "failure", str(e)
    return "failure", "未知步骤"


# ---------------------------------------------------------------- 状态机

def begin_attempt(step_id, gen):
    """派发事务：故障标记、步骤状态、尝试记录、派发日志一起提交。

    返回 None 表示已被重置/暂停、无需派发，或 SQLite 写不了（不发送请求）；
    """
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["generation"] != gen or run["state"] != "running":
            return None
        step = c.execute("SELECT * FROM steps WHERE step_id=?", (step_id,)).fetchone()
        if step is None or step["status"] != "pending":
            return None
        cfg = json.loads(run["config_json"])[step_id]
        fail = bool(run["fail_next"])
        delay = bool(run["delay_next"]) and step_id == "restart"
        attempt_no = step["retries_used"] + 1
        attempt_id = f"g{gen}-{step_id}-{attempt_no}"
        if delay:
            c.execute("UPDATE run SET fail_next=0, delay_next=0, updated_at=? WHERE id=1",
                      (now,))
        else:
            c.execute("UPDATE run SET fail_next=0, updated_at=? WHERE id=1", (now,))
        c.execute("UPDATE steps SET status='running', started_at=? WHERE step_id=?",
                  (now, step_id))
        cur = c.execute(
            "INSERT INTO attempts(step_id, attempt_no, started_at) VALUES (?,?,?)",
            (step_id, attempt_no, now))
        tags = ("［注入故障］" if fail else "") + ("［回执延迟］" if delay else "")
        _event(c, "dispatch",
               f"派发「{step['name']}」第 {attempt_no} 次尝试"
               f"（超时 {cfg['timeout']}s，剩余重试 {cfg['retries'] - step['retries_used']}）"
               f"{tags}", now)
        return {"attempt_id": attempt_id, "row_id": cur.lastrowid,
                "attempt_no": attempt_no, "fail": fail, "delay": delay, "cfg": cfg,
                "step_name": step["name"], "cfg_retries": cfg["retries"]}


def apply_result(pending):
    """结果事务：尝试结果、步骤状态、日志、演练结论一起提交。"""
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT generation FROM run WHERE id=1").fetchone()
        if run["generation"] != pending["generation"]:
            return "stale"
        step = c.execute("SELECT * FROM steps WHERE step_id=?",
                         (pending["step_id"],)).fetchone()
        attempt = c.execute("SELECT id FROM attempts WHERE id=?",
                            (pending["attempt_row_id"],)).fetchone()
        if step is None or attempt is None:
            return "stale"
        now = time.time()
        step_id, name = pending["step_id"], pending["step_name"]
        detail, n = pending["detail"], pending["attempt_no"]
        c.execute("UPDATE attempts SET finished_at=?, result=?, detail=? WHERE id=?",
                  (now, pending["result"], detail, pending["attempt_row_id"]))
        if pending["result"] == "success":
            c.execute("UPDATE steps SET status='success', finished_at=?, detail=?"
                      " WHERE step_id=?", (now, detail, step_id))
            _event(c, "step", f"✔「{name}」第 {n} 次尝试成功：{detail}", now)
            if step_id == "access_post":
                c.execute("UPDATE run SET state='success', verdict='recovered',"
                          " updated_at=? WHERE id=1", (now,))
                _event(c, "run", "演练结束：重启后应用访问缓存成功，判定【已恢复】", now)
        elif pending["result"] == "unclear":
            c.execute("UPDATE steps SET status='waiting', detail=? WHERE step_id=?",
                      (detail, step_id))
            c.execute("UPDATE run SET state='awaiting_confirm', confirm_attempt=?,"
                      " updated_at=? WHERE id=1", (pending["attempt_id"], now))
            _event(c, "confirm", f"⏸「{name}」{detail} → 待确认，停止推进", now)
        else:
            if step["retries_used"] < pending["cfg_retries"]:
                c.execute("UPDATE steps SET status='pending', retries_used=?, detail=?"
                          " WHERE step_id=?",
                          (step["retries_used"] + 1, detail, step_id))
                _event(c, "step", f"✘「{name}」第 {n} 次尝试失败：{detail} → 将重试",
                       now)
            else:
                c.execute("UPDATE steps SET status='failed', finished_at=?, detail=?"
                          " WHERE step_id=?", (now, detail, step_id))
                _event(c, "step", f"✘「{name}」第 {n} 次尝试失败：{detail}", now)
                c.execute("UPDATE run SET state='failed', verdict='failed',"
                          " updated_at=? WHERE id=1", (now,))
                if step_id == "access_post":
                    _event(c, "run", "演练结束：重启后应用访问缓存未成功，未恢复，"
                                     "判定【失败】", now)
                else:
                    _event(c, "run", f"演练结束：「{name}」失败且无剩余重试：{detail}，"
                                     "判定【失败】", now)
    return "saved"


def save_result(pending):
    """补存结果：SQLite 暂时不可写时停在该步骤，恢复后写回原结果，不重发请求。"""
    global _pending_result
    with _pending_lock:
        _pending_result = pending
    warned = False
    try:
        while True:
            try:
                outcome = apply_result(pending)
            except sqlite3.Error as e:
                if not warned:
                    print(f"[drill] 已拿到结果但 SQLite 暂不可写，停在该步骤等待恢复: {e}",
                          flush=True)
                    warned = True
                time.sleep(SAVE_RETRY_INTERVAL)
                continue
            if outcome == "saved":
                if warned:
                    print("[drill] SQLite 写入恢复，已补存原结果，不重发请求", flush=True)
                return
            if outcome == "stale":
                print("[drill] 重置已生效，丢弃旧轮在途/待写结果", flush=True)
                return
            time.sleep(SAVE_RETRY_INTERVAL)
    finally:
        with _pending_lock:
            if _pending_result is pending:
                _pending_result = None


def execute_step(run, step):
    step_id = step["step_id"]
    gen = run["generation"]
    try:
        dispatch = begin_attempt(step_id, gen)
    except sqlite3.Error as e:
        # 派发记录没写成功，绝不发送请求；步骤仍是 pending，稍后重试派发
        print(f"[drill] 派发记录写入失败，暂不发送请求: {e}", flush=True)
        time.sleep(SAVE_RETRY_INTERVAL)
        return
    if dispatch is None:
        return
    result, detail = perform_step(step_id, dispatch["cfg"], dispatch["fail"],
                                  dispatch["delay"], dispatch["attempt_id"])
    save_result({"generation": gen, "step_id": step_id,
                 "step_name": dispatch["step_name"],
                 "attempt_row_id": dispatch["row_id"],
                 "attempt_no": dispatch["attempt_no"],
                 "attempt_id": dispatch["attempt_id"],
                 "result": result, "detail": detail,
                 "cfg_retries": dispatch["cfg_retries"],
                 "since": time.time()})


def dispatcher():
    while True:
        time.sleep(0.2)
        try:
            run = get_run()
            if run["state"] != "running":
                continue  # 暂停/待确认/空闲时，不派发后续步骤与重试
            current = next((s for s in get_steps() if s["status"] != "success"), None)
            if current is None or current["status"] not in ("pending",):
                continue
            execute_step(run, current)
        except Exception as e:
            print(f"[drill] 调度器异常: {e}", flush=True)
            time.sleep(1)


# ---------------------------------------------------------------- 控制操作

def op_start():
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["state"] != "idle":
            return 409, {"error": f"当前状态为 {run['state']}，不能重复开始"}
        c.execute("DELETE FROM steps")
        c.execute("DELETE FROM attempts")
        c.execute("DELETE FROM events")
        for i, (sid, name) in enumerate(STEP_DEFS):
            c.execute("INSERT INTO steps(step_id, idx, name, status) VALUES (?,?,?,'pending')",
                      (sid, i, name))
        c.execute("UPDATE run SET state='running', verdict=NULL, confirm_attempt=NULL,"
                  " fail_next=0, delay_next=0, updated_at=? WHERE id=1", (now,))
        _event(c, "run", "演练开始", now)
    return 200, {"status": "started"}


def op_pause():
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["state"] != "running":
            return 409, {"error": f"当前状态为 {run['state']}，无法暂停"}
        c.execute("UPDATE run SET state='paused', updated_at=? WHERE id=1", (now,))
        _event(c, "run", "已暂停：停止派发后续步骤与重试", now)
    return 200, {"status": "paused"}


def op_resume():
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["state"] != "paused":
            return 409, {"error": f"当前状态为 {run['state']}，无法恢复"}
        c.execute("UPDATE run SET state='running', updated_at=? WHERE id=1", (now,))
        _event(c, "run", "恢复：从停处继续", now)
    return 200, {"status": "running"}


def op_reset():
    global _pending_result
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        gen = run["generation"] + 1
        c.execute("DELETE FROM steps")
        c.execute("DELETE FROM attempts")
        c.execute("DELETE FROM events")
        c.execute("UPDATE run SET state='idle', verdict=NULL, generation=?, fail_next=0,"
                  " delay_next=0, confirm_attempt=NULL, updated_at=? WHERE id=1",
                  (gen, now))
        _event(c, "run", "已重置，可重新开始演练", now)
    # 重置已提交：旧轮在途/待写结果按 generation 丢弃
    with _pending_lock:
        if _pending_result and _pending_result["generation"] != gen:
            _pending_result = None
    return 200, {"status": "idle", "generation": gen}


def op_config(body):
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["state"] != "idle":
            return 409, {"error": "仅空闲状态可修改配置"}
        cfg = json.loads(run["config_json"])
        for sid, _name in STEP_DEFS:
            if sid in body and isinstance(body[sid], dict):
                t = body[sid].get("timeout", cfg[sid]["timeout"])
                r = body[sid].get("retries", cfg[sid]["retries"])
                cfg[sid] = {"timeout": min(60.0, max(0.5, float(t))),
                            "retries": min(5, max(0, int(r)))}
        c.execute("UPDATE run SET config_json=?, updated_at=? WHERE id=1",
                  (json.dumps(cfg), now))
        _event(c, "run", "已更新各步骤超时与重试配置", now)
    return 200, {"status": "ok", "config": cfg}


def op_chaos(body):
    now = time.time()
    kind = (body or {}).get("type")
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["state"] not in ("running", "paused"):
            return 409, {"error": "仅运行中/已暂停可装配故障"}
        if kind == "fail":
            c.execute("UPDATE run SET fail_next=1, updated_at=? WHERE id=1", (now,))
            _event(c, "chaos", "已装配：下一步失败（一次性）", now)
            return 200, {"status": "armed", "type": "fail"}
        if kind == "delay":
            c.execute("UPDATE run SET delay_next=1, updated_at=? WHERE id=1", (now,))
            _event(c, "chaos", "已装配：下一步回执延迟（一次性，作用于重启步骤）", now)
            return 200, {"status": "armed", "type": "delay"}
    return 400, {"error": "未知故障类型"}


def op_confirm(body):
    result = (body or {}).get("result")
    now = time.time()
    with _db_lock, _db(write=True) as c:
        run = c.execute("SELECT * FROM run WHERE id=1").fetchone()
        if run["state"] != "awaiting_confirm":
            return 409, {"error": f"当前状态为 {run['state']}，无需确认"}
        cfg = json.loads(run["config_json"])["restart"]
        step = c.execute("SELECT * FROM steps WHERE step_id='restart'").fetchone()
        if result == "restarted":
            c.execute("UPDATE steps SET status='success', finished_at=?, detail=?"
                      " WHERE step_id='restart'", (now, "值班员确认已重启"))
            c.execute("UPDATE run SET state='running', confirm_attempt=NULL,"
                      " updated_at=? WHERE id=1", (now,))
            _event(c, "confirm", "值班员确认【已重启】→ 继续后续检查", now)
            return 200, {"status": "confirmed", "action": "continue"}
        if result == "not_restarted":
            if step["retries_used"] < cfg["retries"]:
                c.execute("UPDATE steps SET status='pending', retries_used=?, detail=?"
                          " WHERE step_id='restart'",
                          (step["retries_used"] + 1, "确认未重启，等待重试"))
                c.execute("UPDATE run SET state='running', confirm_attempt=NULL,"
                          " updated_at=? WHERE id=1", (now,))
                _event(c, "confirm",
                       f"值班员确认【未重启】→ 按设置重试"
                       f"（第 {step['retries_used'] + 1} 次重试）", now)
                return 200, {"status": "confirmed", "action": "retry"}
            c.execute("UPDATE steps SET status='failed', finished_at=?, detail=?"
                      " WHERE step_id='restart'", (now, "确认未重启且无剩余重试"))
            c.execute("UPDATE run SET state='failed', verdict='failed',"
                      " confirm_attempt=NULL, updated_at=? WHERE id=1", (now,))
            _event(c, "run", "演练结束：确认重启未生效且无剩余重试，判定【失败】", now)
            return 200, {"status": "confirmed", "action": "failed"}
    return 400, {"error": "result 须为 restarted 或 not_restarted"}


# ---------------------------------------------------------------- HTTP 接口

class Handler(BaseHTTPRequestHandler):
    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if not n:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode() or "{}")
        except Exception:
            return {}

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/":
            with open(PAGE_PATH, "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if path == "/api/state":
            return self._send(200, full_state())
        return self._send(404, {"error": "not_found"})

    def do_POST(self):
        path = urlparse(self.path).path
        body = self._body()
        ops = {
            "/api/start": lambda: op_start(),
            "/api/pause": lambda: op_pause(),
            "/api/resume": lambda: op_resume(),
            "/api/reset": lambda: op_reset(),
            "/api/config": lambda: op_config(body),
            "/api/chaos": lambda: op_chaos(body),
            "/api/confirm": lambda: op_confirm(body),
        }
        op = ops.get(path)
        if not op:
            return self._send(404, {"error": "not_found"})
        try:
            code, obj = op()
        except Exception as e:
            code, obj = 500, {"error": str(e)}
        return self._send(code, obj)

    def log_message(self, fmt, *args):
        print(f"[orchestrator] {fmt % args}", flush=True)


if __name__ == "__main__":
    init_db()
    threading.Thread(target=dispatcher, daemon=True).start()
    print(f"[orchestrator] listening on :{PORT}, cache={CACHE_URL}, app={APP_URL}, "
          f"db={DB_PATH}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()

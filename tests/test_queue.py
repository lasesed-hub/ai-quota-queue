#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ai-quota-queue 자동 테스트 (표준 라이브러리 unittest 만 사용).

실행:
    python3 -m unittest discover -s tests -v
    # 또는 저장소 루트에서
    python3 -m unittest -v
"""

from __future__ import annotations

import copy
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import ai_quota_queue as aqq  # noqa: E402


# ---------------------------------------------------------------------------
# 테스트 헬퍼
# ---------------------------------------------------------------------------


class FakeClock:
    """가상 시계 — sleep() 이 시간을 진행시킨다."""

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.t = float(start)
        self.sleeps = []

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(float(seconds))
        self.t += float(seconds)


def make_provider(
    name: str = "p",
    *,
    rpm=None,
    rph=None,
    rpd=None,
    tpm=None,
    tph=None,
    tpd=None,
    threshold: float = 0.85,
    in_price: float = 1.0,
    out_price: float = 2.0,
    credit_usd: float = 0.001,
    latency: float = 0.0,
    model: str = "test-model",
):
    raw = {
        "label": f"{name} (test)",
        "default_model": model,
        "limits": {
            "requests": {"minute": rpm, "hour": rph, "day": rpd},
            "tokens": {"minute": tpm, "hour": tph, "day": tpd},
        },
        "pause_threshold": threshold,
        "pricing_usd_per_mtok": {"input": in_price, "output": out_price},
        "credit_usd": credit_usd,
        "latency_seconds": latency,
    }
    return aqq.normalize_provider(name, raw)


def unlimited_provider(name: str = "u", *, latency: float = 1.0, **kw):
    return make_provider(name, rpm=None, rph=None, rpd=None, tpm=None, tph=None, tpd=None,
                         latency=latency, **kw)


def silent(*_args, **_kwargs):
    pass


def run_cli(args, state_path=None, providers_path=None, cwd=None, timeout=60):
    cmd = [sys.executable, str(ROOT / "ai_quota_queue.py")] + list(args)
    if state_path is not None and "--state" not in args:
        cmd[2:2] = ["--state", str(state_path)]
    if providers_path is not None and "--providers" not in args:
        idx = cmd.index("--state") + 2 if "--state" in cmd else 2
        cmd[idx:idx] = ["--providers", str(providers_path)]
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        cwd=str(cwd or ROOT),
        timeout=timeout,
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
    )


class TempDirTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.state_path = self.tmp / "state.json"
        self.providers_path = self.tmp / "providers.json"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def write_providers(self, providers):
        doc = {
            "version": 1,
            "_note": "test fixture",
            "providers": {
                name: {
                    "label": cfg.get("label"),
                    "default_model": cfg["default_model"],
                    "limits": cfg["limits"],
                    "pause_threshold": cfg["pause_threshold"],
                    "pricing_usd_per_mtok": cfg["pricing_usd_per_mtok"],
                    "credit_usd": cfg["credit_usd"],
                    "latency_seconds": cfg["latency_seconds"],
                }
                for name, cfg in providers.items()
            },
        }
        self.providers_path.write_text(json.dumps(doc), encoding="utf-8")

    def make_queue(self, providers=None, clock=None):
        if clock is None:
            clock_fn = time_now
        elif callable(clock):
            clock_fn = clock
        else:
            clock_fn = clock.now
        if providers is not None:
            return aqq.QuotaQueue(
                self.state_path,
                providers_path=self.providers_path,
                providers=providers,
                clock=clock_fn,
            )
        return aqq.QuotaQueue(self.state_path, providers_path=self.providers_path,
                              clock=clock_fn)


def time_now() -> float:
    return 1_700_000_000.0


# ---------------------------------------------------------------------------
# 1. TokenBucket
# ---------------------------------------------------------------------------


class TokenBucketTests(unittest.TestCase):
    def test_full_bucket_available(self):
        b = aqq.TokenBucket.full(rate=2.0, capacity=10.0, now=100.0)
        self.assertEqual(b.available(100.0), 10.0)

    def test_refill_caps_at_capacity(self):
        b = aqq.TokenBucket(rate=2.0, capacity=10.0, tokens=0.0, last_refill=0.0)
        b.refill(3.0)
        self.assertEqual(b.tokens, 6.0)
        b.refill(100.0)
        self.assertEqual(b.tokens, 10.0)

    def test_time_until_zero_when_enough(self):
        b = aqq.TokenBucket.full(rate=1.0, capacity=5.0, now=0.0)
        self.assertEqual(b.time_until(5.0, 0.0), 0.0)
        self.assertEqual(b.time_until(3.0, 0.0), 0.0)

    def test_time_until_computes_wait(self):
        b = aqq.TokenBucket(rate=2.0, capacity=10.0, tokens=4.0, last_refill=0.0)
        self.assertAlmostEqual(b.time_until(10.0, 0.0), 3.0)
        b.refill(1.0)  # tokens=6
        self.assertAlmostEqual(b.time_until(10.0, 1.0), 2.0)

    def test_consume_and_time_advance(self):
        b = aqq.TokenBucket.full(rate=1.0, capacity=5.0, now=0.0)
        b.consume(3.0, 0.0)
        self.assertEqual(b.tokens, 2.0)
        self.assertAlmostEqual(b.time_until(4.0, 0.0), 2.0)
        b.consume(4.0, 2.0)
        self.assertEqual(b.tokens, 0.0)

    def test_consume_underflow_raises(self):
        b = aqq.TokenBucket.full(rate=1.0, capacity=5.0, now=0.0)
        with self.assertRaises(ValueError):
            b.consume(6.0, 0.0)

    def test_invalid_bucket_params(self):
        with self.assertRaises(ValueError):
            aqq.TokenBucket(rate=0, capacity=1, tokens=0, last_refill=0)
        with self.assertRaises(ValueError):
            aqq.TokenBucket(rate=1, capacity=-1, tokens=0, last_refill=0)

    def test_dict_roundtrip(self):
        b = aqq.TokenBucket.full(rate=2.5, capacity=8.0, now=42.0)
        b.consume(1.5, 42.0)
        clone = aqq.TokenBucket.from_dict(b.to_dict())
        self.assertAlmostEqual(clone.rate, b.rate)
        self.assertAlmostEqual(clone.capacity, b.capacity)
        self.assertAlmostEqual(clone.tokens, b.tokens)
        self.assertAlmostEqual(clone.last_refill, b.last_refill)

    def test_backwards_clock_does_not_break(self):
        b = aqq.TokenBucket(rate=1.0, capacity=5.0, tokens=2.0, last_refill=10.0)
        b.refill(5.0)  # now < last_refill → 무시
        self.assertEqual(b.tokens, 2.0)


# ---------------------------------------------------------------------------
# 2. 제공자 설정 로더 · 검증
# ---------------------------------------------------------------------------


class ProviderConfigTests(TempDirTest):
    def test_default_doc_has_expected_providers(self):
        doc = aqq.default_providers_doc()
        self.assertIn("providers", doc)
        for name in ("openai", "anthropic", "google", "ollama"):
            self.assertIn(name, doc["providers"])
        parsed = aqq.providers_from_doc(doc)
        for cfg in parsed.values():
            self.assertIn("limits", cfg)
            self.assertIn("pricing_usd_per_mtok", cfg)
            self.assertGreater(cfg["credit_usd"], 0)

    def test_load_providers_creates_default_file(self):
        path = self.tmp / "nested" / "providers.json"
        providers = aqq.load_providers(path)
        self.assertTrue(path.exists())
        self.assertIn("openai", providers)
        data = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(data["version"], 1)

    def test_load_providers_reads_custom_file(self):
        self.write_providers({"myai": make_provider("myai", rpm=7, tpm=7000)})
        providers = aqq.load_providers(self.providers_path)
        self.assertIn("myai", providers)
        self.assertEqual(providers["myai"]["limits"]["requests"]["minute"], 7.0)
        self.assertIsNone(providers["myai"]["limits"]["requests"]["hour"])

    def test_zero_limit_means_unlimited(self):
        cfg = make_provider("z", rpm=0, tpm=0)
        self.assertIsNone(cfg["limits"]["requests"]["minute"])
        self.assertIsNone(cfg["limits"]["tokens"]["minute"])

    def test_invalid_json_file_raises(self):
        self.providers_path.write_text("{not json", encoding="utf-8")
        with self.assertRaises(ValueError):
            aqq.load_providers(self.providers_path)

    def test_invalid_threshold_raises(self):
        for bad in (0, 1.5, -0.2, "high", True):
            with self.assertRaises(ValueError):
                make_provider("bad", threshold=bad)

    def test_invalid_limit_raises(self):
        with self.assertRaises(ValueError):
            make_provider("bad", rpm=-1)

    def test_invalid_credit_usd_raises(self):
        with self.assertRaises(ValueError):
            make_provider("bad", credit_usd=0)

    def test_invalid_latency_raises(self):
        with self.assertRaises(ValueError):
            make_provider("bad", latency=-0.5)

    def test_empty_providers_raises(self):
        with self.assertRaises(ValueError):
            aqq.providers_from_doc({"providers": {}})


# ---------------------------------------------------------------------------
# 3. 큐 기본 기능 (enqueue / 저장 / 우선순위 / pause / reset)
# ---------------------------------------------------------------------------


class QueueBasicsTests(TempDirTest):
    def setUp(self):
        super().setUp()
        self.providers = {
            "p": make_provider("p", rpm=100, rph=10000, rpd=100000,
                               tpm=10_000_000, tph=100_000_000, tpd=1_000_000_000,
                               latency=0.0),
            "q": make_provider("q", rpm=100, rph=10000, rpd=100000,
                               tpm=10_000_000, tph=100_000_000, tpd=1_000_000_000,
                               latency=0.0),
        }
        self.write_providers(self.providers)

    def test_enqueue_assigns_ids_and_defaults(self):
        q = self.make_queue(self.providers)
        j1 = q.enqueue("첫 작업", provider="p")
        j2 = q.enqueue("둘째 작업", provider="q", priority="high", tokens_in=10, tokens_out=5)
        self.assertEqual(j1["id"], 1)
        self.assertEqual(j2["id"], 2)
        self.assertEqual(j1["status"], "queued")
        self.assertEqual(j1["priority"], "normal")
        self.assertEqual(j1["model"], "test-model")
        self.assertEqual(j1["tokens_in"], 1200)
        self.assertEqual(j1["tokens_out"], 400)
        self.assertEqual(j2["priority"], "high")
        self.assertEqual(j2["tokens_in"], 10)

    def test_enqueue_rejects_unknown_provider(self):
        q = self.make_queue(self.providers)
        with self.assertRaises(ValueError):
            q.enqueue("x", provider="nope")
        self.assertEqual(q.state["jobs"], [])

    def test_enqueue_rejects_bad_priority(self):
        q = self.make_queue(self.providers)
        with self.assertRaises(ValueError):
            q.enqueue("x", provider="p", priority="urgent")

    def test_enqueue_rejects_empty_title(self):
        q = self.make_queue(self.providers)
        with self.assertRaises(ValueError):
            q.enqueue("   ", provider="p")

    def test_enqueue_rejects_bad_tokens_and_requests(self):
        q = self.make_queue(self.providers)
        with self.assertRaises(ValueError):
            q.enqueue("x", provider="p", tokens_in=-1)
        with self.assertRaises(ValueError):
            q.enqueue("x", provider="p", tokens_out=-5)
        with self.assertRaises(ValueError):
            q.enqueue("x", provider="p", tokens_in=0, tokens_out=0)
        with self.assertRaises(ValueError):
            q.enqueue("x", provider="p", requests=0)

    def test_state_persists_across_instances(self):
        q = self.make_queue(self.providers)
        q.enqueue("지속성 확인", provider="p", tokens_in=111, tokens_out=222)
        q2 = self.make_queue(self.providers)
        self.assertEqual(len(q2.state["jobs"]), 1)
        self.assertEqual(q2.state["jobs"][0]["title"], "지속성 확인")
        self.assertEqual(q2.state["next_job_id"], 2)

    def test_next_queued_job_priority_then_fifo(self):
        q = self.make_queue(self.providers, clock=FakeClock(1000.0))
        q.enqueue("low-1", provider="p", priority="low")
        q.enqueue("normal-1", provider="p", priority="normal")
        q.enqueue("high-1", provider="p", priority="high")
        q.enqueue("normal-2", provider="p", priority="normal")
        order = []
        st = copy.deepcopy(q.state)
        while True:
            job = aqq.next_queued_job(st)
            if job is None:
                break
            order.append(job["title"])
            job["status"] = "done"
        self.assertEqual(order, ["high-1", "normal-1", "normal-2", "low-1"])

    def test_next_queued_job_skips_non_queued(self):
        q = self.make_queue(self.providers)
        j1 = q.enqueue("done-job", provider="p")
        q.enqueue("queued-job", provider="p")
        q.state["jobs"][0]["status"] = "done"
        nxt = aqq.next_queued_job(q.state)
        self.assertEqual(nxt["title"], "queued-job")
        self.assertEqual(j1["id"], 1)

    def test_pause_resume_persist(self):
        q = self.make_queue(self.providers)
        q.enqueue("a", provider="p")
        q.pause("점검 시간")
        q2 = self.make_queue(self.providers)
        self.assertTrue(q2.state["paused"])
        self.assertEqual(q2.state["pause_reason"], "점검 시간")
        q2.resume()
        q3 = self.make_queue(self.providers)
        self.assertFalse(q3.state["paused"])
        self.assertIsNone(q3.state["pause_reason"])

    def test_reset_clears_queue_usage_counters_but_keeps_providers_file(self):
        q = self.make_queue(self.providers)
        q.enqueue("a", provider="p")
        q.run(dry_run=False, emit=silent)
        self.assertEqual(q.state["counters"]["jobs_completed"], 1)
        self.assertTrue(q.state["usage"].get("p"))
        q.pause("x")
        q.reset()
        self.assertEqual(q.state["jobs"], [])
        self.assertEqual(q.state["usage"], {})
        self.assertEqual(q.state["buckets"], {})
        self.assertEqual(q.state["next_job_id"], 1)
        self.assertFalse(q.state["paused"])
        self.assertEqual(q.state["counters"]["jobs_completed"], 0)
        self.assertTrue(self.providers_path.exists())

    def test_cost_compare_rejects_unknown_provider(self):
        q = self.make_queue(self.providers)
        with self.assertRaises(ValueError):
            q.cost_compare(provider="ghost", jobs=3)


# ---------------------------------------------------------------------------
# 4. 쿼터 체크 및 순차 스케줄링
# ---------------------------------------------------------------------------


class QuotaAndSchedulingTests(TempDirTest):
    def _state(self):
        return aqq.new_state()

    def _job(self, jid=1, requests=1, tokens_in=100, tokens_out=50, priority="normal"):
        return aqq.make_job(jid, f"job-{jid}", "p", "m", priority, tokens_in, tokens_out,
                            requests, created_at=float(jid))

    def test_usage_sum_and_required_wait(self):
        now = 100.0
        events = [
            {"ts": 10.0, "requests": 1, "tokens": 500},
            {"ts": 70.0, "requests": 2, "tokens": 1000},
            {"ts": 95.0, "requests": 1, "tokens": 200},
        ]
        self.assertEqual(aqq.usage_sum(events, now, 60.0, "requests"), 3.0)
        self.assertEqual(aqq.usage_sum(events, now, 30.0, "requests"), 1.0)
        self.assertEqual(aqq.usage_sum(events, now, 60.0, "tokens"), 1200.0)
        # 분 윈도에서 요청 한도 4: 현재 3 + demand 2 = 5 > 4 → ts=70 이벤트(2개)가 빠져야 2 <= 4? 
        # ts=70 + 60 = 130 → wait 30
        self.assertAlmostEqual(
            aqq.required_wait(events, 60.0, 4.0, 2.0, now, "requests"), 30.0
        )
        # 이미 들어갈 수 있으면 0
        self.assertEqual(aqq.required_wait(events, 60.0, 10.0, 2.0, now, "requests"), 0.0)

    def test_check_quota_allows_when_under_limits(self):
        cfg = make_provider("p", rpm=60, rph=1000, rpd=10000,
                            tpm=1_000_000, tph=10_000_000, tpd=100_000_000)
        st = self._state()
        d = aqq.check_quota(st, cfg, self._job(), now=0.0)
        self.assertTrue(d.allowed)
        self.assertEqual(d.wait_seconds, 0.0)

    def test_check_quota_token_bucket_blocks_after_burst(self):
        cfg = make_provider("p", rpm=10, threshold=0.8)  # soft=8, cap=2, rate=8/60
        st = self._state()
        now = 0.0
        for _ in range(2):
            d = aqq.check_quota(st, cfg, self._job(requests=1), now=now)
            self.assertTrue(d.allowed)
            aqq._consume_buckets(st, cfg, self._job(requests=1), now)
            aqq.record_event(st, "p", now, 1, 150, kind="job", job_id=1)
        d = aqq.check_quota(st, cfg, self._job(requests=1), now=now)
        self.assertFalse(d.allowed)
        self.assertAlmostEqual(d.wait_seconds, 1.0 / (8.0 / 60.0), places=4)
        self.assertIn("버킷", d.reason)

    def test_check_quota_sliding_minute_threshold(self):
        cfg = make_provider("p", rpm=4, threshold=0.5)  # soft=2, cap=1, rate=2/60
        st = self._state()
        # t=0 에 요청 2건을 이미 사용한 상황 (버킷은 _ensure_buckets 가 가득 찬 상태로 생성)
        aqq.record_event(st, "p", 0.0, 2, 300, kind="job", job_id=1)
        d = aqq.check_quota(st, cfg, self._job(requests=1), now=0.0)
        self.assertFalse(d.allowed)
        self.assertAlmostEqual(d.wait_seconds, 60.0, places=3)
        self.assertIn("requests/minute", d.reason)
        self.assertIn("한도 임박", d.reason)

    def test_check_quota_day_window_wait(self):
        cfg = make_provider("p", rpd=2, threshold=0.85)  # soft=1.7
        st = self._state()
        aqq.record_event(st, "p", 0.0, 1, 150, kind="job", job_id=1)
        d = aqq.check_quota(st, cfg, self._job(requests=1), now=0.0)
        self.assertFalse(d.allowed)
        self.assertAlmostEqual(d.wait_seconds, 86400.0, places=2)
        self.assertIn("requests/day", d.reason)

    def test_check_quota_tokens_minute(self):
        cfg = make_provider("p", tpm=10_000, threshold=0.8)  # soft=8000
        st = self._state()
        job = self._job(tokens_in=3000, tokens_out=1000)  # 4000 tok
        aqq.record_event(st, "p", 0.0, 1, 5000, kind="job", job_id=1)
        d = aqq.check_quota(st, cfg, job, now=0.0)
        self.assertFalse(d.allowed)
        self.assertIn("tokens/minute", d.reason)
        self.assertAlmostEqual(d.wait_seconds, 60.0, places=2)

    def test_single_job_bigger_than_limit_is_rejected_as_oversized(self):
        cfg = make_provider("p", tpm=5000, threshold=0.8)
        st = self._state()
        job = self._job(tokens_in=8000, tokens_out=1000)  # 9000 > 5000
        aqq.record_event(st, "p", 0.0, 1, 1000, kind="job", job_id=1)
        d = aqq.check_quota(st, cfg, job, now=0.0)
        self.assertFalse(d.allowed)
        self.assertTrue(d.oversized)
        self.assertEqual(d.wait_seconds, 0.0)  # 기다려도 소용없으므로 대기 시간 없음
        self.assertIn("단일 작업", d.reason)
        self.assertIn("oversized task", d.reason)
        self.assertIn("거부", d.reason)
        self.assertIn("tokens/minute", d.reason)

    def test_oversized_job_rejected_even_when_window_is_empty(self):
        # 회귀 테스트: 예전에는 사용량 집계 구간이 비어 있으면 한도 초과 단일 작업을 허용했다.
        cfg = make_provider("p", tpm=5000, threshold=0.8)
        st = self._state()  # 사용량 이벤트 0건 = 윈도가 완전히 빔
        job = self._job(tokens_in=4000, tokens_out=2000)  # 6000 > 5000
        d = aqq.check_quota(st, cfg, job, now=0.0)
        self.assertFalse(d.allowed)
        self.assertTrue(d.oversized)
        self.assertEqual(d.wait_seconds, 0.0)
        self.assertIn("oversized task", d.reason)
        self.assertNotIn("대기", d.reason)

    def test_oversized_request_count_rejected(self):
        cfg = make_provider("p", rpm=4, threshold=0.5)
        st = self._state()
        job = self._job(requests=5)  # 요청 5건 > 분당 한도 4
        d = aqq.check_quota(st, cfg, job, now=0.0)
        self.assertFalse(d.allowed)
        self.assertTrue(d.oversized)
        self.assertEqual(d.wait_seconds, 0.0)
        self.assertIn("requests/minute", d.reason)
        self.assertIn("oversized task", d.reason)

    def test_oversized_job_fails_in_run_and_others_continue(self):
        cfg = make_provider("p", tpm=5000, threshold=0.8, latency=0.0)
        st = self._state()
        big = self._job(1, tokens_in=8000, tokens_out=1000)  # 9000 > 5000 → 거부
        small = self._job(2, tokens_in=1000, tokens_out=500)  # 1500 <= 5000 → 실행
        st["jobs"].extend([big, small])
        rep = aqq.execute_queue(st, {"p": cfg}, dry_run=True, start_time=0.0, emit=silent)
        self.assertEqual(rep["jobs_done"], 1)
        self.assertEqual(rep["jobs_rejected"], 1)
        self.assertEqual(rep["total_wait_seconds"], 0.0)
        self.assertEqual([r["id"] for r in rep["rejected"]], [1])
        self.assertEqual(st["jobs"][0]["status"], "failed")
        self.assertIn("oversized task", st["jobs"][0]["error"])
        self.assertEqual(st["jobs"][1]["status"], "done")
        self.assertEqual(rep["jobs"][0]["id"], 2)
        # 사용량 원장에는 실행된 작업(2번) 1건만 기록된다
        self.assertEqual(len(st["usage"]["p"]), 1)
        self.assertEqual(st["usage"]["p"][0]["job_id"], 2)

    def test_oversized_job_real_run_does_not_wait_or_sleep(self):
        cfg = make_provider("p", rpm=2, threshold=0.5, latency=0.0)
        st = self._state()
        st["jobs"].append(self._job(1, requests=3))  # 3 > rpm 2 → oversized
        clock = FakeClock(start=0.0)
        rep = aqq.execute_queue(
            st, {"p": cfg}, dry_run=False, start_time=clock.now(),
            clock_fn=clock.now, sleep_fn=clock.sleep, emit=silent,
        )
        self.assertEqual(rep["jobs_done"], 0)
        self.assertEqual(rep["jobs_rejected"], 1)
        self.assertEqual(clock.sleeps, [])  # 기다리지 않는다
        self.assertEqual(st["jobs"][0]["status"], "failed")
        self.assertIsNone(st["jobs"][0].get("started_at"))
        self.assertEqual(st["usage"], {})
        self.assertEqual(rep["stopped_reason"], None)

    def test_dry_run_sequential_and_auto_pause(self):
        cfg = make_provider("p", rpm=10, threshold=0.8, latency=0.0)
        st = self._state()
        for i in range(1, 11):
            st["jobs"].append(self._job(i))
        st["next_job_id"] = 11
        rep = aqq.execute_queue(st, {"p": cfg}, dry_run=True, start_time=0.0, emit=silent)
        self.assertEqual(rep["jobs_done"], 10)
        self.assertEqual(rep["jobs_remaining"], 0)
        self.assertGreaterEqual(len(rep["auto_pauses"]), 1)
        self.assertGreater(rep["total_wait_seconds"], 0.0)
        # 동시성 1: 작업 구간이 겹치지 않는다
        jobs = rep["jobs"]
        for prev, nxt in zip(jobs, jobs[1:]):
            self.assertLessEqual(prev["finish_offset"], nxt["start_offset"] + 1e-9)
        # 결과물당 크레딧 = cost * 10
        per_job = aqq.compute_cost(cfg, 100, 50)["credits"]
        self.assertAlmostEqual(rep["credits"], round(per_job * 10, 6), places=5)
        # 마지막 작업은 실제로 대기 후 시작했는지
        self.assertTrue(any(j["waited_before_seconds"] > 0 for j in rep["jobs"][1:]))

    def test_priority_order_in_run(self):
        cfg = unlimited_provider("p", latency=0.0)
        st = self._state()
        st["jobs"].append(aqq.make_job(1, "low", "p", "m", "low", 100, 100, 1, 1.0))
        st["jobs"].append(aqq.make_job(2, "normal", "p", "m", "normal", 100, 100, 1, 2.0))
        st["jobs"].append(aqq.make_job(3, "high", "p", "m", "high", 100, 100, 1, 3.0))
        work = copy.deepcopy(st)
        rep = aqq.execute_queue(work, {"p": cfg}, dry_run=True, start_time=0.0, emit=silent)
        self.assertEqual([j["id"] for j in rep["jobs"]], [3, 2, 1])
        self.assertEqual([j["status"] for j in st["jobs"]], ["queued", "queued", "queued"])
        self.assertEqual([j["status"] for j in work["jobs"]], ["done", "done", "done"])

    def test_no_auto_pause_when_limits_generous(self):
        cfg = unlimited_provider("p", latency=2.0)
        st = self._state()
        for i in range(1, 4):
            st["jobs"].append(self._job(i))
        rep = aqq.execute_queue(st, {"p": cfg}, dry_run=True, start_time=0.0, emit=silent)
        self.assertEqual(len(rep["auto_pauses"]), 0)
        self.assertEqual(rep["total_wait_seconds"], 0.0)
        self.assertAlmostEqual(rep["elapsed_seconds"], 6.0)
        self.assertEqual([j["start_offset"] for j in rep["jobs"]], [0.0, 2.0, 4.0])

    def test_dry_run_does_not_mutate_state(self):
        q = self.make_queue({
            "p": make_provider("p", rpm=4, threshold=0.5, latency=0.0),
        })
        for i in range(4):
            q.enqueue(f"작업 {i}", provider="p", tokens_in=100, tokens_out=50)
        before = json.dumps(q.state, sort_keys=True, ensure_ascii=False)
        rep = q.run(dry_run=True, emit=silent)
        after = json.dumps(q.state, sort_keys=True, ensure_ascii=False)
        self.assertEqual(before, after)
        self.assertEqual(rep["jobs_done"], 4)
        self.assertEqual(q.state["jobs"][0]["status"], "queued")
        reloaded = self.make_queue({"p": make_provider("p", rpm=4, threshold=0.5)})
        self.assertEqual(reloaded.state["counters"]["jobs_completed"], 0)
        self.assertEqual(reloaded.state["usage"], {})

    def test_manual_pause_blocks_run_until_resume(self):
        q = self.make_queue({"p": unlimited_provider("p", latency=0.0)})
        q.enqueue("a", provider="p")
        q.pause("점검")
        rep = q.run(dry_run=True, emit=silent)
        self.assertEqual(rep["jobs_done"], 0)
        self.assertEqual(rep["stopped_reason"], "paused")
        rep_real = q.run(dry_run=False, emit=silent)
        self.assertEqual(rep_real["jobs_done"], 0)
        q.resume()
        rep2 = q.run(dry_run=True, emit=silent)
        self.assertEqual(rep2["jobs_done"], 1)

    def test_limit_option(self):
        q = self.make_queue({"p": unlimited_provider("p", latency=1.0)})
        for i in range(4):
            q.enqueue(f"j{i}", provider="p")
        rep = q.run(dry_run=True, limit=2, emit=silent)
        self.assertEqual(rep["jobs_done"], 2)
        self.assertEqual(rep["jobs_remaining"], 2)  # 시뮬레이션 복사본 기준 남은 대기 2건
        rep_real = q.run(dry_run=False, limit=1, emit=silent)
        self.assertEqual(rep_real["jobs_done"], 1)
        reloaded = self.make_queue({"p": unlimited_provider("p", latency=1.0)})
        self.assertEqual(aqq.count_jobs(reloaded.state, "done"), 1)
        self.assertEqual(aqq.count_jobs(reloaded.state, "queued"), 3)

    def test_real_run_persists_results_and_usage(self):
        q = self.make_queue({
            "p": make_provider("p", rpm=1000, rph=100000, rpd=1000000,
                               tpm=100_000_000, tph=100_000_000, tpd=100_000_000,
                               latency=0.0, in_price=1.0, out_price=2.0),
        })
        j1 = q.enqueue("real-1", provider="p", tokens_in=1000, tokens_out=500)
        j2 = q.enqueue("real-2", provider="p", tokens_in=1000, tokens_out=500)
        rep = q.run(dry_run=False, emit=silent)
        self.assertEqual(rep["jobs_done"], 2)
        reloaded = self.make_queue({
            "p": make_provider("p", rpm=1000, rph=100000, rpd=1000000,
                               tpm=100_000_000, tph=100_000_000, tpd=100_000_000,
                               latency=0.0),
        })
        jobs = reloaded.state["jobs"]
        self.assertEqual([j["status"] for j in jobs], ["done", "done"])
        self.assertEqual(jobs[0]["id"], j1["id"])
        self.assertEqual(jobs[1]["id"], j2["id"])
        self.assertEqual(jobs[0]["credits"], 2.0)  # (1000*1 + 500*2)/1e6 = $0.002 = 2 credits
        self.assertEqual(reloaded.state["counters"]["jobs_completed"], 2)
        self.assertAlmostEqual(
            reloaded.state["counters"]["credits_spent"],
            round(jobs[0]["credits"] + jobs[1]["credits"], 6),
            places=5,
        )
        usage = reloaded.state["usage"]["p"]
        self.assertEqual(len(usage), 2)
        self.assertEqual(sum(e["requests"] for e in usage), 2)
        self.assertEqual(sum(e["tokens"] for e in usage), 3000)
        self.assertIn("p", reloaded.state["buckets"])
        self.assertIn("requests_minute", reloaded.state["buckets"]["p"])

    def test_real_run_with_virtual_clock_waits(self):
        cfg = make_provider("p", rpm=4, threshold=0.5, latency=1.0)  # soft=2
        st = self._state()
        for i in range(1, 5):
            st["jobs"].append(self._job(i))
        clock = FakeClock(start=0.0)
        rep = aqq.execute_queue(
            st, {"p": cfg}, dry_run=False, start_time=clock.now(),
            clock_fn=clock.now, sleep_fn=clock.sleep, emit=silent,
        )
        self.assertEqual(rep["jobs_done"], 4)
        self.assertGreaterEqual(len(rep["auto_pauses"]), 1)
        self.assertTrue(any(s > 0 for s in clock.sleeps))
        self.assertAlmostEqual(rep["elapsed_seconds"], clock.now(), places=6)
        self.assertEqual(st["jobs"][0]["status"], "done")
        self.assertEqual(st["counters"]["jobs_completed"], 4)

    def test_real_run_max_wait_stops_with_pause(self):
        cfg = make_provider("p", rpd=2, threshold=0.85, latency=0.0)
        st = self._state()
        st["jobs"].append(self._job(1))
        st["jobs"].append(self._job(2))
        clock = FakeClock(start=0.0)
        rep = aqq.execute_queue(
            st, {"p": cfg}, dry_run=False, start_time=clock.now(),
            clock_fn=clock.now, sleep_fn=clock.sleep, max_wait=10.0, emit=silent,
        )
        self.assertEqual(rep["jobs_done"], 1)
        self.assertEqual(rep["stopped_reason"], "max_wait")
        self.assertTrue(st["paused"])
        self.assertIn("--max-wait", st["pause_reason"])
        self.assertEqual(st["auto_pause"]["provider"], "p")

    def test_unknown_provider_job_marked_failed_in_real_run(self):
        st = self._state()
        st["jobs"].append(self._job(1))
        st["jobs"][0]["provider"] = "ghost"
        rep = aqq.execute_queue(st, {}, dry_run=False, start_time=0.0,
                                clock_fn=lambda: 0.0, sleep_fn=lambda s: None, emit=silent)
        self.assertEqual(rep["jobs_done"], 0)
        self.assertEqual(st["jobs"][0]["status"], "failed")

    def test_day_window_auto_pause_simulation(self):
        cfg = make_provider("p", rpd=2, threshold=0.85, latency=0.0)
        st = self._state()
        st["jobs"].append(self._job(1))
        st["jobs"].append(self._job(2))
        rep = aqq.execute_queue(st, {"p": cfg}, dry_run=True, start_time=0.0, emit=silent)
        self.assertEqual(rep["jobs_done"], 2)
        self.assertEqual(len(rep["auto_pauses"]), 1)
        self.assertAlmostEqual(rep["auto_pauses"][0]["wait_seconds"], 86400.0, places=2)
        self.assertIn("requests/day", rep["auto_pauses"][0]["reason"])
        self.assertAlmostEqual(rep["jobs"][1]["start_offset"], 86400.0, places=2)

    def test_auto_pause_counter_increments(self):
        cfg = make_provider("p", rpm=4, threshold=0.5, latency=0.0)
        st = self._state()
        for i in range(1, 5):
            st["jobs"].append(self._job(i))
        rep = aqq.execute_queue(st, {"p": cfg}, dry_run=True, start_time=0.0, emit=silent)
        self.assertEqual(st["counters"]["auto_pauses"], len(rep["auto_pauses"]))
        self.assertGreaterEqual(st["counters"]["auto_pauses"], 1)

    def test_fmt_helpers(self):
        self.assertEqual(aqq.fmt_int(12345), "12,345")
        self.assertEqual(aqq.fmt_duration(0.0), "0.0초")
        self.assertEqual(aqq.fmt_duration(2.5), "2.5초")
        self.assertEqual(aqq.fmt_duration(125.0), "2분 5.0초")
        self.assertEqual(aqq.fmt_duration(3725.0), "1시간 2분")


# ---------------------------------------------------------------------------
# 5. cost-compare
# ---------------------------------------------------------------------------


class CostCompareTests(unittest.TestCase):
    def test_cost_compare_identity_and_waste(self):
        cfg = make_provider("p", rpm=10, rph=1000, rpd=10000, threshold=0.85,
                            in_price=1.0, out_price=2.0, credit_usd=0.001, latency=1.0)
        res = aqq.cost_compare(
            cfg, jobs=20, tokens_in=1000, tokens_out=500,
            parallel=5, backoff_base=2.0, backoff_max=60.0, retry_waste=1.0,
        )
        # 건당 유효 크레딧: (1000*1 + 500*2)/1e6 = $0.002 = 2.0 credits
        self.assertEqual(res["per_job_useful_credits"], 2.0)
        self.assertEqual(res["sequential"]["useful_credits"], 40.0)
        self.assertEqual(res["sequential"]["total_credits"], 40.0)
        self.assertEqual(res["sequential"]["wasted_credits"], 0.0)
        self.assertEqual(res["sequential"]["retries_429"], 0)
        # 병렬: 429 재시도 발생, 낭비 = 재시도 수 × 입력 토큰 비용(1.0 credit)
        self.assertGreater(res["parallel"]["retries_429"], 0)
        self.assertEqual(
            res["parallel"]["wasted_credits"], float(res["parallel"]["retries_429"]) * 1.0
        )
        self.assertAlmostEqual(
            res["parallel"]["total_credits"],
            res["parallel"]["useful_credits"] + res["parallel"]["wasted_credits"],
            places=5,
        )
        # 결과물당 '유효' 크레딧은 동일
        self.assertTrue(res["same_useful_credits_per_deliverable"])
        self.assertTrue(res["sequential_credit_identity_verified"])
        self.assertEqual(
            res["parallel"]["credits_per_deliverable_useful"],
            res["sequential"]["credits_per_deliverable_useful"],
        )
        # 병렬 총 크레딧/건 > 순차 총 크레딧/건
        self.assertGreater(
            res["parallel"]["total_credits_per_deliverable"],
            res["sequential"]["total_credits_per_deliverable"],
        )
        # 순차가 더 느리다 (일부러 조절)
        self.assertGreater(res["sequential"]["elapsed_seconds"], res["parallel"]["elapsed_seconds"])
        self.assertGreater(res["saved"]["extra_seconds"], 0)
        self.assertEqual(res["saved"]["retries_avoided"], res["parallel"]["retries_429"])
        self.assertAlmostEqual(
            res["saved"]["wasted_credits"], res["parallel"]["wasted_credits"], places=5
        )
        # JSON 직렬화 가능
        json.dumps(res, ensure_ascii=False)

    def test_cost_compare_retry_waste_zero(self):
        cfg = make_provider("p", rpm=10, latency=1.0)
        res = aqq.cost_compare(cfg, jobs=20, tokens_in=1000, tokens_out=500,
                               parallel=5, retry_waste=0.0)
        self.assertGreater(res["parallel"]["retries_429"], 0)
        self.assertEqual(res["parallel"]["wasted_credits"], 0.0)
        self.assertEqual(res["parallel"]["total_credits"], res["sequential"]["total_credits"])
        self.assertTrue(res["same_useful_credits_per_deliverable"])

    def test_cost_compare_no_limits_no_429(self):
        cfg = unlimited_provider("u", latency=1.0)
        res = aqq.cost_compare(cfg, jobs=20, tokens_in=1000, tokens_out=500,
                               parallel=5, retry_waste=1.0)
        self.assertEqual(res["parallel"]["retries_429"], 0)
        self.assertEqual(res["parallel"]["wasted_credits"], 0.0)
        self.assertAlmostEqual(res["sequential"]["elapsed_seconds"], 20.0, places=3)
        self.assertAlmostEqual(res["parallel"]["elapsed_seconds"], 4.0, places=3)
        self.assertEqual(res["parallel"]["total_credits"], res["sequential"]["total_credits"])

    def test_cost_compare_zero_price_provider(self):
        cfg = make_provider("free", in_price=0.0, out_price=0.0, latency=0.0,
                            rpm=100000, rph=10000000, rpd=100000000)
        res = aqq.cost_compare(cfg, jobs=5, tokens_in=1000, tokens_out=500, parallel=2)
        self.assertEqual(res["per_job_useful_credits"], 0.0)
        self.assertEqual(res["sequential"]["total_credits"], 0.0)
        self.assertTrue(res["same_useful_credits_per_deliverable"])

    def test_cost_compare_validation(self):
        cfg = make_provider("p", rpm=10)
        with self.assertRaises(ValueError):
            aqq.cost_compare(cfg, jobs=0)
        with self.assertRaises(ValueError):
            aqq.cost_compare(cfg, tokens_in=0, tokens_out=0)
        with self.assertRaises(ValueError):
            aqq.cost_compare(cfg, tokens_in=-1)
        with self.assertRaises(ValueError):
            aqq.cost_compare(cfg, parallel=0)
        with self.assertRaises(ValueError):
            aqq.cost_compare(cfg, retry_waste=-0.1)

    def test_format_cost_compare_contains_key_lines(self):
        cfg = make_provider("p", rpm=10, latency=1.0)
        res = aqq.cost_compare(cfg, jobs=20, tokens_in=1000, tokens_out=500, parallel=5)
        text = aqq.format_cost_compare(res)
        self.assertIn("비용 비교", text)
        self.assertIn("결과물당 유효 크레딧", text)
        self.assertIn("동일", text)
        self.assertIn("429", text)
        self.assertIn("가정", text)

    def test_parallel_burst_converges_for_tight_limits(self):
        cfg = make_provider("p", rpd=2, threshold=0.85, latency=0.0)
        res = aqq.simulate_parallel_burst(2, cfg, 100, 50, parallel=2,
                                         backoff_base=1.0, backoff_max=10.0)
        self.assertEqual(res["jobs_done"], 2)
        self.assertEqual(res["admitted"], 2)
        self.assertAlmostEqual(res["elapsed_seconds"], 0.0, places=3)

    def test_parallel_burst_validation(self):
        cfg = make_provider("p", rpm=10)
        with self.assertRaises(ValueError):
            aqq.simulate_parallel_burst(0, cfg, 10, 10, parallel=2)
        with self.assertRaises(ValueError):
            aqq.simulate_parallel_burst(1, cfg, 10, 10, parallel=0)


# ---------------------------------------------------------------------------
# 6. CLI 통합 테스트 (subprocess)
# ---------------------------------------------------------------------------


class CliTests(TempDirTest):
    def setUp(self):
        super().setUp()
        fast = make_provider(
            "fast", rpm=1000, rph=100000, rpd=1000000,
            tpm=100_000_000, tph=1_000_000_000, tpd=10_000_000_000,
            latency=0.0, in_price=1.0, out_price=2.0,
        )
        tiny = make_provider("tiny", rpm=4, threshold=0.5, latency=0.0)
        self.write_providers({"fast": fast, "tiny": tiny})

    def test_help_and_version(self):
        r = run_cli(["--help"], state_path=self.state_path, providers_path=self.providers_path)
        self.assertEqual(r.returncode, 0)
        for word in ("enqueue", "status", "run", "pause", "resume", "cost-compare", "reset"):
            self.assertIn(word, r.stdout)
        r2 = run_cli(["--version"], state_path=self.state_path, providers_path=self.providers_path)
        self.assertEqual(r2.returncode, 0)
        self.assertIn(aqq.__version__, r2.stdout)

    def test_full_cli_lifecycle_json(self):
        st, pv = self.state_path, self.providers_path
        # enqueue
        r = run_cli(["enqueue", "보고서", "요약", "--provider", "fast", "--priority", "high",
                     "--tokens-in", "1000", "--tokens-out", "500", "--json"],
                    state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0, r.stderr)
        job = json.loads(r.stdout)
        self.assertEqual(job["id"], 1)
        self.assertEqual(job["title"], "보고서 요약")
        self.assertEqual(job["priority"], "high")

        # status
        r = run_cli(["status", "--json"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0, r.stderr)
        status = json.loads(r.stdout)
        self.assertEqual(status["counts"].get("queued"), 1)
        self.assertFalse(status["paused"])

        # run --dry-run (상태 미변경)
        r = run_cli(["run", "--dry-run", "--json"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0, r.stderr)
        rep = json.loads(r.stdout)
        self.assertTrue(rep["dry_run"])
        self.assertEqual(rep["jobs_done"], 1)
        self.assertEqual(rep["jobs"][0]["credits"], 2.0)
        r = run_cli(["status", "--json"], state_path=st, providers_path=pv)
        self.assertEqual(json.loads(r.stdout)["counts"].get("queued"), 1)

        # pause → run 차단
        r = run_cli(["pause", "점검 중"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0)
        r = run_cli(["run", "--json"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(json.loads(r.stdout)["stopped_reason"], "paused")

        # resume → 실제 run
        r = run_cli(["resume"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0)
        r = run_cli(["run", "--json"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0, r.stderr)
        rep = json.loads(r.stdout)
        self.assertEqual(rep["jobs_done"], 1)
        self.assertFalse(rep["dry_run"])
        r = run_cli(["status", "--json"], state_path=st, providers_path=pv)
        status = json.loads(r.stdout)
        self.assertEqual(status["counts"].get("done"), 1)
        self.assertEqual(status["jobs"][0]["credits"], 2.0)
        self.assertEqual(status["providers"]["fast"]["usage"]["requests"]["minute"]["used"], 1)

        # cost-compare
        r = run_cli(["cost-compare", "--provider", "tiny", "--jobs", "8", "--parallel", "4",
                     "--json"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0, r.stderr)
        cc = json.loads(r.stdout)
        self.assertTrue(cc["same_useful_credits_per_deliverable"])
        self.assertGreater(cc["parallel"]["retries_429"], 0)

        # reset
        r = run_cli(["reset", "--json"], state_path=st, providers_path=pv)
        self.assertEqual(r.returncode, 0)
        r = run_cli(["status", "--json"], state_path=st, providers_path=pv)
        status = json.loads(r.stdout)
        self.assertFalse(status["counts"])
        self.assertEqual(status["jobs"], [])

    def test_global_option_after_subcommand(self):
        # --state / --providers 를 서브커맨드 뒤에 써도 동작해야 한다
        r = run_cli(["enqueue", "hello", "--provider", "fast",
                     "--state", str(self.state_path), "--providers", str(self.providers_path)])
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertTrue(self.state_path.exists())
        r = run_cli(["status", "--state", str(self.state_path),
                     "--providers", str(self.providers_path)])
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("hello", r.stdout)

    def test_human_output_dry_run_shows_auto_pause(self):
        for i in range(4):
            run_cli(["enqueue", f"작업{i}", "--provider", "tiny"], state_path=self.state_path,
                    providers_path=self.providers_path)
        r = run_cli(["run", "--dry-run"], state_path=self.state_path, providers_path=self.providers_path)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("AUTO-PAUSE", r.stdout)
        self.assertIn("Dry-run 시뮬레이션 요약", r.stdout)
        self.assertIn("Dry-run은 상태 파일을 변경하지 않았습니다", r.stdout)

    def test_human_status_and_compare_output(self):
        run_cli(["enqueue", "상태 테스트", "--provider", "fast"],
                state_path=self.state_path, providers_path=self.providers_path)
        r = run_cli(["status"], state_path=self.state_path, providers_path=self.providers_path)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("ai-quota-queue 상태", r.stdout)
        self.assertIn("상태 테스트", r.stdout)
        self.assertIn("제공자 한도 사용량", r.stdout)
        r = run_cli(["cost-compare", "--provider", "tiny", "--jobs", "8", "--parallel", "4"],
                    state_path=self.state_path, providers_path=self.providers_path)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("비용 비교", r.stdout)
        self.assertIn("결과물당 유효 크레딧", r.stdout)

    def test_error_exit_codes(self):
        r = run_cli(["enqueue", "x", "--provider", "ghost"],
                    state_path=self.state_path, providers_path=self.providers_path)
        self.assertEqual(r.returncode, 2)
        self.assertIn("알 수 없는 provider", r.stderr)
        r = run_cli(["enqueue"], state_path=self.state_path, providers_path=self.providers_path)
        self.assertNotEqual(r.returncode, 0)
        r = run_cli(["bogus-command"], state_path=self.state_path, providers_path=self.providers_path)
        self.assertNotEqual(r.returncode, 0)

    def test_invalid_providers_file_reports_error(self):
        bad = self.tmp / "bad_providers.json"
        bad.write_text("[]", encoding="utf-8")
        r = run_cli(["status"], state_path=self.state_path, providers_path=bad)
        self.assertEqual(r.returncode, 2)
        self.assertIn("오류", r.stderr)


# ---------------------------------------------------------------------------
# 7. 저장소 위생 · 개인정보 미포함 검증
# ---------------------------------------------------------------------------


class RepoHygieneTests(unittest.TestCase):
    SKIP_DIRS = {".git", "__pycache__", ".ai-quota-queue", ".venv", "venv"}

    def _repo_text_files(self):
        for path in ROOT.rglob("*"):
            if not path.is_file():
                continue
            if any(part in self.SKIP_DIRS for part in path.parts):
                continue
            if path.suffix in {".py", ".md", ".json", ".txt", ".yml", ".yaml"} or path.name in {
                "LICENSE", ".gitignore"
            }:
                yield path

    def test_repo_files_exist(self):
        for name in ("ai_quota_queue.py", "README.md", "LICENSE", ".gitignore",
                     "tests/test_queue.py"):
            self.assertTrue((ROOT / name).exists(), f"missing {name}")

    def test_no_personal_contact_patterns_in_repo(self):
        phone_re = re.compile(r"(?<!\d)01[0-9][-\s]?\d{3,4}[-\s]?\d{4}(?!\d)")
        email_re = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
        violations = []
        for path in self._repo_text_files():
            text = path.read_text(encoding="utf-8", errors="ignore")
            for m in phone_re.finditer(text):
                violations.append(f"{path.name}: phone-like {m.group(0)}")
            for m in email_re.finditer(text):
                violations.append(f"{path.name}: email-like {m.group(0)}")
        self.assertEqual(violations, [], f"개인정보 패턴이 발견됨: {violations}")

    def test_readme_mentions_all_commands_and_english(self):
        text = (ROOT / "README.md").read_text(encoding="utf-8")
        for cmd in ("enqueue", "status", "run --dry-run", "pause", "resume",
                    "cost-compare", "reset"):
            self.assertIn(cmd, text, f"README 에 '{cmd}' 누락")
        self.assertIn("English", text)
        self.assertIn("MIT", text)

    def test_gitignore_ignores_python_and_local_state(self):
        gi = (ROOT / ".gitignore").read_text(encoding="utf-8")
        self.assertIn("__pycache__", gi)
        self.assertIn(".ai-quota-queue", gi)
        self.assertIn(".env", gi)

    def test_license_is_mit(self):
        lic = (ROOT / "LICENSE").read_text(encoding="utf-8")
        self.assertIn("MIT License", lic)
        self.assertIn("Permission is hereby granted", lic)

    def test_py_compiles_without_syntax_errors(self):
        import py_compile

        for py in (ROOT / "ai_quota_queue.py", ROOT / "tests" / "test_queue.py"):
            py_compile.compile(str(py), doraise=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)

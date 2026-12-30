#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ai-quota-queue — AI 할당량 폭식 방지 · 순차 실행 큐 스케줄러.

여러 AI 서비스(OpenAI · Anthropic · Google · Ollama …)를 병렬로 두드리면
분당/시간당/일일 한도를 한꺼번에 태우고 429(Too Many Requests) 재시도 폭풍이
발생한다. 이 도구는:

  * 작업별 우선순위(high / normal / low)와 예상 토큰·요청 수를 등록한 뒤
  * 제공자별 토큰 버킷 + 롤링 윈도(분/시간/일) 한도를 지켜
  * 동시성 1(순차 실행)로 하나씩만 실행하고, 한도 임박 시 자동 일시정지(Pause)
    → 대기 → 재개(Sequential)한다.
  * 모델과 입력/출력 토큰은 그대로이므로 **결과물당 유효 크레딧은 동일**하고,
    429 재시도로 낭비되던 크레딧만 0으로 줄인다. (`cost-compare` 로 수치 비교)

설계 원칙
  * Python 3.9+ 표준 라이브러리만 사용 (외부 의존성 0)
  * 네트워크 요청 없음 · API 키 저장 없음 · 100% 로컬 JSON 상태
  * 실제 AI API 호출기는 포함하지 않는다. 이 도구는 "언제 무엇을 어떤 순서로
    얼마나 쓸지" 를 정하는 스케줄러/원장(ledger)이며, `run` 은 큐를 순차 소진하며
    사용량을 기록한다.

라이선스: MIT (LICENSE 참고)
"""

from __future__ import annotations

import argparse
import copy
import datetime as _dt
import heapq
import json
import os
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

__version__ = "1.0.1"

# ---------------------------------------------------------------------------
# 상수 & 기본 경로
# ---------------------------------------------------------------------------

STATE_VERSION = 1
DEFAULT_STATE_PATH = Path.home() / ".ai-quota-queue" / "state.json"
ENV_STATE = "AI_QUOTA_QUEUE_STATE"
ENV_PROVIDERS = "AI_QUOTA_QUEUE_PROVIDERS"

#: 우선순위 → 정렬 키 (작을수록 먼저)
PRIORITIES: Dict[str, int] = {"high": 0, "normal": 1, "low": 2}
PRIORITY_ORDER: Tuple[str, ...] = ("high", "normal", "low")

#: 롤링 윈도 정의 (이름, 초)
WINDOWS: Tuple[Tuple[str, float], ...] = (
    ("minute", 60.0),
    ("hour", 3600.0),
    ("day", 86400.0),
)
MAX_WINDOW: float = 86400.0

#: 토큰 버킷 버스트 용량 = 분당 소프트 한도 × 이 비율 (나머지는 리필로 조금씩)
BUCKET_BURST_RATIO = 0.25

_EPS = 1e-9

RESOURCE_KEYS = ("requests", "tokens")
WINDOW_LABEL_KO = {"minute": "분", "hour": "시", "day": "일"}
RESOURCE_LABEL_KO = {"requests": "요청", "tokens": "토큰"}


# ---------------------------------------------------------------------------
# 토큰 버킷 (분당 리필 페이싱)
# ---------------------------------------------------------------------------


@dataclass
class TokenBucket:
    """고전적인 토큰 버킷.

    ``rate`` (초당 토큰/요청 충전량), ``capacity`` (최대 버스트 용량).
    ``time_until(amount, now)`` 로 현재 시각 기준 ``amount`` 만큼 채워지는 데
    걸리는 대기 시간을 계산한다.
    """

    rate: float
    capacity: float
    tokens: float
    last_refill: float

    def __post_init__(self) -> None:
        self.rate = float(self.rate)
        self.capacity = float(self.capacity)
        self.tokens = float(self.tokens)
        self.last_refill = float(self.last_refill)
        if not (self.rate > 0):
            raise ValueError("TokenBucket rate must be > 0")
        if not (self.capacity > 0):
            raise ValueError("TokenBucket capacity must be > 0")
        if self.tokens > self.capacity:
            self.tokens = self.capacity

    @classmethod
    def full(cls, rate: float, capacity: float, now: float) -> "TokenBucket":
        return cls(rate=rate, capacity=capacity, tokens=capacity, last_refill=now)

    def refill(self, now: float) -> None:
        now = float(now)
        if now > self.last_refill:
            elapsed = now - self.last_refill
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.last_refill = now

    def available(self, now: float) -> float:
        self.refill(now)
        return self.tokens

    def time_until(self, amount: float, now: float) -> float:
        """``amount`` 만큼 버킷이 차기까지 필요한 대기 초(==0 이면 충분)."""
        self.refill(now)
        amount = float(amount)
        if amount <= 0:
            return 0.0
        if self.tokens + _EPS >= amount:
            return 0.0
        return max(0.0, (amount - self.tokens) / self.rate)

    def consume(self, amount: float, now: float) -> None:
        self.refill(now)
        amount = float(amount)
        if amount < 0:
            raise ValueError("consume amount must be >= 0")
        if amount > self.tokens + 1e-6:
            raise ValueError(
                f"TokenBucket underflow: want {amount:.6f}, have {self.tokens:.6f}"
            )
        self.tokens = max(0.0, self.tokens - amount)

    def to_dict(self) -> Dict[str, float]:
        return {
            "rate": self.rate,
            "capacity": self.capacity,
            "tokens": self.tokens,
            "last_refill": self.last_refill,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TokenBucket":
        return cls(
            rate=data["rate"],
            capacity=data["capacity"],
            tokens=data.get("tokens", data["capacity"]),
            last_refill=data.get("last_refill", 0.0),
        )


# ---------------------------------------------------------------------------
# 제공자(provider) 프로필 기본값 · 로더 · 검증
# ---------------------------------------------------------------------------
# NOTE: 아래 한도·단가는 벤더 공식 문서의 최신 수치를 단정하는 값이 아니다.
#       "예시 기본값" 이며, 사용자는 providers.json 에서 본인 플랜에 맞게 수정한다.


def default_providers_doc() -> Dict[str, Any]:
    return {
        "version": 1,
        "_note": (
            "예시 기본값입니다. 본인 플랜의 실제 분당/시간당/일일 한도와 단가로 "
            "수정하세요. 0 또는 null = 해당 한도 없음(무제한). "
            "pause_threshold: 이 비율에 닿기 전에 자동 일시정지 (0~1). "
            "credit_usd: 1 credit 이 몇 USD 인지 (기본 0.001 = $0.001)."
        ),
        "providers": {
            "openai": {
                "label": "OpenAI (예시)",
                "default_model": "gpt-4o-mini",
                "limits": {
                    "requests": {"minute": 30, "hour": 600, "day": 3000},
                    "tokens": {"minute": 60000, "hour": 1000000, "day": 10000000},
                },
                "pause_threshold": 0.85,
                "pricing_usd_per_mtok": {"input": 0.15, "output": 0.60},
                "credit_usd": 0.001,
                "latency_seconds": 6.0,
            },
            "anthropic": {
                "label": "Anthropic (예시)",
                "default_model": "claude-3-5-haiku",
                "limits": {
                    "requests": {"minute": 20, "hour": 400, "day": 2000},
                    "tokens": {"minute": 80000, "hour": 1200000, "day": 12000000},
                },
                "pause_threshold": 0.85,
                "pricing_usd_per_mtok": {"input": 0.80, "output": 4.00},
                "credit_usd": 0.001,
                "latency_seconds": 8.0,
            },
            "google": {
                "label": "Google Gemini (예시 · 무료 티어 감각)",
                "default_model": "gemini-2.0-flash",
                "limits": {
                    "requests": {"minute": 15, "hour": 300, "day": 1000},
                    "tokens": {"minute": 60000, "hour": 600000, "day": 3000000},
                },
                "pause_threshold": 0.85,
                "pricing_usd_per_mtok": {"input": 0.10, "output": 0.40},
                "credit_usd": 0.001,
                "latency_seconds": 2.0,
            },
            "ollama": {
                "label": "Ollama (로컬 · 예시)",
                "default_model": "llama3.1:8b",
                "limits": {
                    "requests": {"minute": 60, "hour": 3600, "day": 100000},
                    "tokens": {"minute": 1000000, "hour": 60000000, "day": 1000000000},
                },
                "pause_threshold": 0.85,
                "pricing_usd_per_mtok": {"input": 0.0, "output": 0.0},
                "credit_usd": 0.001,
                "latency_seconds": 10.0,
            },
        },
    }


def _norm_limit(value: Any, label: str) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label}: 숫자 또는 null 이어야 합니다 (받음: {value!r})")
    v = float(value)
    if v < 0:
        raise ValueError(f"{label}: 0 이상이어야 합니다 (받음: {value!r})")
    if v == 0:
        return None  # 0 == 무제한
    return v


def normalize_provider(name: str, raw: Dict[str, Any]) -> Dict[str, Any]:
    """제공자 설정 1개를 검증·정규화해 사전(dict)으로 돌려준다."""
    if not isinstance(raw, dict):
        raise ValueError(f"provider '{name}': 설정은 JSON 객체여야 합니다")
    limits_raw = raw.get("limits") or {}
    if not isinstance(limits_raw, dict):
        raise ValueError(f"provider '{name}': limits 는 JSON 객체여야 합니다")

    limits: Dict[str, Dict[str, Optional[float]]] = {}
    for resource in RESOURCE_KEYS:
        src = limits_raw.get(resource) or {}
        if not isinstance(src, dict):
            raise ValueError(
                f"provider '{name}': limits.{resource} 는 JSON 객체여야 합니다"
            )
        limits[resource] = {}
        for wname, _ in WINDOWS:
            limits[resource][wname] = _norm_limit(
                src.get(wname), f"{name}.limits.{resource}.{wname}"
            )

    threshold = raw.get("pause_threshold", 0.85)
    if (
        isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not (0 < float(threshold) <= 1)
    ):
        raise ValueError(
            f"provider '{name}': pause_threshold 는 0 초과 1 이하이어야 합니다 "
            f"(받음: {threshold!r})"
        )

    pricing_raw = raw.get("pricing_usd_per_mtok") or {}
    if not isinstance(pricing_raw, dict):
        raise ValueError(
            f"provider '{name}': pricing_usd_per_mtok 는 JSON 객체여야 합니다"
        )
    p_in = pricing_raw.get("input", 0.0) or 0.0
    p_out = pricing_raw.get("output", 0.0) or 0.0
    for label, val in (("input", p_in), ("output", p_out)):
        if isinstance(val, bool) or not isinstance(val, (int, float)) or val < 0:
            raise ValueError(
                f"provider '{name}': pricing_usd_per_mtok.{label} 는 0 이상 숫자여야 합니다"
            )

    credit_usd = raw.get("credit_usd", 0.001)
    if credit_usd is None:
        credit_usd = 0.001
    if (
        isinstance(credit_usd, bool)
        or not isinstance(credit_usd, (int, float))
        or float(credit_usd) <= 0
    ):
        raise ValueError(
            f"provider '{name}': credit_usd 는 0 초과 숫자여야 합니다 (받음: {credit_usd!r})"
        )

    latency = raw.get("latency_seconds", 0.0)
    if latency is None:
        latency = 0.0
    if (
        isinstance(latency, bool)
        or not isinstance(latency, (int, float))
        or float(latency) < 0
    ):
        raise ValueError(
            f"provider '{name}': latency_seconds 는 0 이상 숫자여야 합니다 "
            f"(받음: {latency!r})"
        )

    return {
        "name": name,
        "label": str(raw.get("label", name)),
        "default_model": str(raw.get("default_model", "default")),
        "limits": limits,
        "pause_threshold": float(threshold),
        "pricing_usd_per_mtok": {"input": float(p_in), "output": float(p_out)},
        "credit_usd": float(credit_usd),
        "latency_seconds": float(latency),
    }


def providers_from_doc(doc: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    if not isinstance(doc, dict):
        raise ValueError("providers 설정 파일 최상위는 JSON 객체여야 합니다")
    raw_providers = doc.get("providers", doc)
    if not isinstance(raw_providers, dict) or not raw_providers:
        raise ValueError("providers 설정에 'providers' 객체가 비어 있습니다")
    out: Dict[str, Dict[str, Any]] = {}
    for name, raw in raw_providers.items():
        if name.startswith("_") or name in ("version",):
            continue
        out[name] = normalize_provider(name, raw)
    if not out:
        raise ValueError("providers 설정에 유효한 제공자가 하나도 없습니다")
    return out


def _atomic_write_json(path: Path, data: Any, *, mode: int = 0o600) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
        try:
            os.chmod(tmp_name, mode)
        except OSError:
            pass
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def load_providers(
    path: Optional[Path], *, create_if_missing: bool = True
) -> Dict[str, Dict[str, Any]]:
    """providers.json 을 읽는다. 없으면 예시 기본값으로 파일을 생성한다."""
    if path is None:
        return providers_from_doc(default_providers_doc())
    path = Path(path)
    if not path.exists():
        if not create_if_missing:
            raise FileNotFoundError(f"providers 파일이 없습니다: {path}")
        doc = default_providers_doc()
        _atomic_write_json(path, doc, mode=0o644)
        return providers_from_doc(doc)
    try:
        with path.open("r", encoding="utf-8") as fh:
            doc = json.load(fh)
    except json.JSONDecodeError as exc:
        raise ValueError(f"providers 파일 JSON 파싱 실패 ({path}): {exc}") from exc
    return providers_from_doc(doc)


# ---------------------------------------------------------------------------
# 상태(State) · 작업(Job) · 사용량 원장(ledger)
# ---------------------------------------------------------------------------


def new_state() -> Dict[str, Any]:
    return {
        "version": STATE_VERSION,
        "paused": False,
        "pause_reason": None,
        "auto_pause": None,
        "next_job_id": 1,
        "jobs": [],
        "usage": {},
        "buckets": {},
        "counters": {
            "jobs_completed": 0,
            "auto_pauses": 0,
            "credits_spent": 0.0,
        },
    }


def _merge_state_defaults(state: Dict[str, Any]) -> Dict[str, Any]:
    base = new_state()
    for key, val in base.items():
        if key not in state or state[key] is None:
            if key in ("jobs", "usage", "buckets", "counters") and key in state and state[key] is not None:
                continue
            state[key] = val
    if not isinstance(state.get("jobs"), list):
        state["jobs"] = []
    if not isinstance(state.get("usage"), dict):
        state["usage"] = {}
    if not isinstance(state.get("buckets"), dict):
        state["buckets"] = {}
    counters = state.get("counters")
    if not isinstance(counters, dict):
        counters = {}
        state["counters"] = counters
    for k, v in base["counters"].items():
        counters.setdefault(k, v)
    if not isinstance(state.get("next_job_id"), int) or state["next_job_id"] < 1:
        max_id = max((j.get("id", 0) for j in state["jobs"] if isinstance(j, dict)), default=0)
        state["next_job_id"] = int(max_id) + 1
    return state


def load_state(path: Optional[Path]) -> Dict[str, Any]:
    if path is None:
        return new_state()
    path = Path(path)
    if not path.exists():
        return new_state()
    try:
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
    except json.JSONDecodeError as exc:
        raise ValueError(f"상태 파일 JSON 파싱 실패 ({path}): {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"상태 파일 최상위는 JSON 객체여야 합니다 ({path})")
    return _merge_state_defaults(data)


def save_state(path: Optional[Path], state: Dict[str, Any]) -> None:
    if path is None:
        return
    _atomic_write_json(Path(path), state, mode=0o600)


def job_total_tokens(job: Dict[str, Any]) -> int:
    return int(job["tokens_in"]) + int(job["tokens_out"])


def make_job(
    job_id: int,
    title: str,
    provider: str,
    model: str,
    priority: str,
    tokens_in: int,
    tokens_out: int,
    requests: int,
    created_at: float,
) -> Dict[str, Any]:
    return {
        "id": int(job_id),
        "title": str(title),
        "provider": str(provider),
        "model": str(model),
        "priority": str(priority),
        "tokens_in": int(tokens_in),
        "tokens_out": int(tokens_out),
        "requests": int(requests),
        "status": "queued",  # queued | done | failed
        "created_at": float(created_at),
        "started_at": None,
        "finished_at": None,
        "credits": None,
        "usd": None,
        "attempts": 0,
    }


def compute_cost(cfg: Dict[str, Any], tokens_in: int, tokens_out: int) -> Dict[str, float]:
    """모델·입출력 토큰만으로 결정되는 '결과물 1건의 유효 비용'."""
    pricing = cfg["pricing_usd_per_mtok"]
    usd = (
        float(tokens_in) * float(pricing["input"]) / 1_000_000.0
        + float(tokens_out) * float(pricing["output"]) / 1_000_000.0
    )
    credits = usd / float(cfg["credit_usd"])
    return {"usd": round(usd, 10), "credits": round(credits, 6)}


def record_event(
    state: Dict[str, Any],
    provider: str,
    ts: float,
    requests: int,
    tokens: int,
    *,
    kind: str = "job",
    job_id: Optional[int] = None,
) -> None:
    state.setdefault("usage", {}).setdefault(provider, []).append(
        {
            "ts": float(ts),
            "requests": int(requests),
            "tokens": int(tokens),
            "kind": kind,
            "job_id": job_id,
        }
    )


def prune_usage(state: Dict[str, Any], now: float) -> None:
    cutoff = float(now) - MAX_WINDOW
    usage = state.get("usage") or {}
    for provider in list(usage.keys()):
        events = usage.get(provider) or []
        kept = [e for e in events if isinstance(e, dict) and float(e.get("ts", 0.0)) > cutoff]
        if kept:
            usage[provider] = kept
        else:
            usage[provider] = []


def usage_sum(
    events: Iterable[Dict[str, Any]], now: float, window_s: float, resource: str
) -> float:
    cutoff = float(now) - float(window_s)
    total = 0.0
    for e in events:
        if float(e.get("ts", 0.0)) > cutoff:
            total += float(e.get(resource, 0))
    return total


def required_wait(
    events: Iterable[Dict[str, Any]],
    window_s: float,
    limit_eff: float,
    demand: float,
    now: float,
    resource: str,
) -> float:
    """롤링 윈도에서 ``demand`` 를 추가로 받아들일 수 있을 때까지의 대기 초."""
    cutoff = float(now) - float(window_s)
    active = sorted(
        (e for e in events if float(e.get("ts", 0.0)) > cutoff),
        key=lambda e: float(e.get("ts", 0.0)),
    )
    used = sum(float(e.get(resource, 0)) for e in active)
    if used + demand <= limit_eff + _EPS:
        return 0.0
    remaining = used
    for e in active:
        remaining -= float(e.get(resource, 0))
        if remaining + demand <= limit_eff + _EPS:
            return max(0.0, float(e["ts"]) + float(window_s) - float(now))
    if active:
        return max(0.0, float(active[-1]["ts"]) + float(window_s) - float(now))
    return 0.0


# ---------------------------------------------------------------------------
# 쿼터 체크 (슬라이딩 윈도 + 토큰 버킷)
# ---------------------------------------------------------------------------


@dataclass
class QuotaDecision:
    allowed: bool
    reason: str = ""
    wait_seconds: float = 0.0
    #: True = 단일 작업 자체가 제공자의 하드 한도(limit)보다 커서 기다려도 실행 불가
    oversized: bool = False


def _soft_minute_limit(limit: Optional[float], threshold: float) -> Optional[float]:
    if not limit:
        return None
    return max(limit * threshold, 1e-6)


def _ensure_buckets(state: Dict[str, Any], cfg: Dict[str, Any], now: float) -> None:
    """제공자의 분당 토큰 버킷을 없으면 만들고, 설정이 바뀌었으면 맞춘다."""
    name = cfg["name"]
    store = state.setdefault("buckets", {}).setdefault(name, {})
    threshold = float(cfg["pause_threshold"])
    limits = cfg.get("limits") or {}
    for resource in RESOURCE_KEYS:
        limit_m = (limits.get(resource) or {}).get("minute")
        soft = _soft_minute_limit(limit_m, threshold)
        key = f"{resource}_minute"
        if soft is None:
            store.pop(key, None)
            continue
        rate = soft / 60.0
        capacity = max(1.0 if resource == "requests" else 1e-6, soft * BUCKET_BURST_RATIO)
        existing = store.get(key)
        rebuild = False
        if not isinstance(existing, dict):
            rebuild = True
        else:
            try:
                if (
                    abs(float(existing.get("rate", 0.0)) - rate) > 1e-12
                    or abs(float(existing.get("capacity", 0.0)) - capacity) > 1e-12
                ):
                    rebuild = True
            except (TypeError, ValueError):
                rebuild = True
        if rebuild:
            store[key] = TokenBucket.full(rate=rate, capacity=capacity, now=now).to_dict()


def _consume_buckets(
    state: Dict[str, Any], cfg: Dict[str, Any], job: Dict[str, Any], now: float
) -> None:
    name = cfg["name"]
    _ensure_buckets(state, cfg, now)
    store = state["buckets"][name]
    demands = {"requests": int(job["requests"]), "tokens": job_total_tokens(job)}
    for resource, demand in demands.items():
        key = f"{resource}_minute"
        if key not in store:
            continue
        bucket = TokenBucket.from_dict(store[key])
        need = min(float(demand), bucket.capacity)
        bucket.consume(need, now)
        store[key] = bucket.to_dict()


def check_quota(
    state: Dict[str, Any], cfg: Dict[str, Any], job: Dict[str, Any], now: float
) -> QuotaDecision:
    """작업 1건을 지금 시작해도 되는지 검사한다.

    검사 4종:
      0. **oversized task 거부**: 단일 작업의 요청 수/토큰 수가 어느 하드 한도
         (``limit``)라도 초과하면, 사용량 창이 비어 있어도 기다리는 것으로는 실행할
         수 없다(창에 아무리 기다려도 한도보다 큰 작업은 들어가지 않는다). 따라서
         ``allowed=False, oversized=True, wait_seconds=0`` 으로 즉시 거부한다.
      1. 롤링 윈도(분/시간/일) 요청·토큰 사용량이 소프트 기준(한도×pause_threshold)
         을 넘지 않는가. 작업 1건이 소프트 기준보다 크면 하드 한도까지 허용한다.
      2. 분당 토큰 버킷(리필 페이싱)에 작업 비용만큼 여유가 있는가.

    하나라도 부족하면 ``allowed=False`` 와 필요한 최대 대기 시간을 돌려준다.
    """
    name = cfg["name"]
    threshold = float(cfg["pause_threshold"])
    limits = cfg.get("limits") or {}
    now = float(now)

    demands = {"requests": float(job["requests"]), "tokens": float(job_total_tokens(job))}

    # 0) oversized task: 단일 작업이 하드 한도 자체보다 크면 빈 창이어도 실행 불가 → 거부.
    oversized_parts: List[str] = []
    for resource in RESOURCE_KEYS:
        demand = demands[resource]
        res_limits = limits.get(resource) or {}
        for wname, _ws in WINDOWS:
            limit = res_limits.get(wname)
            if not limit:
                continue
            if demand > float(limit) + _EPS:
                oversized_parts.append(
                    f"{resource}/{wname} {demand:,.0f} > 한도 {float(limit):,.0f}"
                )
    if oversized_parts:
        return QuotaDecision(
            allowed=False,
            reason=(
                "단일 작업이 제공자 한도를 초과(oversized task) → 실행 거부: "
                + " · ".join(oversized_parts)
                + " (작업을 나누거나 providers.json 의 한도를 확인하세요)"
            ),
            wait_seconds=0.0,
            oversized=True,
        )

    _ensure_buckets(state, cfg, now)
    buckets = state["buckets"][name]
    events = (state.get("usage") or {}).get(name, [])

    waits: List[float] = []
    reasons: List[str] = []

    for resource in RESOURCE_KEYS:
        demand = demands[resource]
        res_limits = limits.get(resource) or {}

        # 1) 롤링 윈도 (분/시간/일) — demand <= limit 은 위 0)에서 이미 보장된다.
        for wname, ws in WINDOWS:
            limit = res_limits.get(wname)
            if not limit:
                continue
            used = usage_sum(events, now, ws, resource)
            soft = float(limit) * threshold

            eff = soft if demand <= soft + _EPS else float(limit)
            if used + demand > eff + _EPS:
                w = required_wait(events, ws, eff, demand, now, resource)
                waits.append(w)
                reasons.append(
                    f"{resource}/{wname} 한도 임박: {used:,.0f}+{demand:,.0f} > "
                    f"{eff:,.1f} (한도 {limit:,.0f}의 {threshold:.0%})"
                )

        # 2) 분당 토큰 버킷 (부드러운 페이싱)
        key = f"{resource}_minute"
        if key in buckets:
            bucket = TokenBucket.from_dict(buckets[key])
            need = min(demand, bucket.capacity)
            avail = bucket.available(now)
            if avail + _EPS < need:
                w = bucket.time_until(need, now)
                waits.append(w)
                reasons.append(
                    f"{resource}/minute 버킷 여유 부족: 잔여 {avail:,.2f} < 필요 {need:,.2f}"
                )

    max_wait = max(waits) if waits else 0.0
    if max_wait > _EPS:
        return QuotaDecision(
            allowed=False,
            reason=" · ".join(reasons),
            wait_seconds=float(max_wait),
        )
    return QuotaDecision(allowed=True)


# ---------------------------------------------------------------------------
# 실행 엔진 (순차 · 동시성 1 · Dry-run 가상 시계)
# ---------------------------------------------------------------------------


def count_jobs(state: Dict[str, Any], status: Optional[str] = None) -> int:
    jobs = state.get("jobs") or []
    if status is None:
        return len(jobs)
    return sum(1 for j in jobs if j.get("status") == status)


def next_queued_job(state: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """우선순위(high→normal→low) → 먼저 들어온 순(created_at, id)."""
    queued = [j for j in (state.get("jobs") or []) if j.get("status") == "queued"]
    if not queued:
        return None
    queued.sort(
        key=lambda j: (
            PRIORITIES.get(j.get("priority", "normal"), PRIORITIES["normal"]),
            float(j.get("created_at", 0.0)),
            int(j.get("id", 0)),
        )
    )
    return queued[0]


def _fmt_clock(ts: float) -> str:
    try:
        return _dt.datetime.fromtimestamp(float(ts)).strftime("%H:%M:%S")
    except (OverflowError, OSError, ValueError):
        return "--:--:--"


def fmt_int(value: Any) -> str:
    try:
        return f"{int(round(float(value))):,}"
    except (TypeError, ValueError):
        return str(value)


def fmt_duration(seconds: float) -> str:
    s = max(0.0, float(seconds))
    if s <= 0.0:
        return "0.0초"
    if s < 60:
        if s < 0.05:
            return f"{s * 1000:.0f}ms"
        return f"{s:.1f}초"
    if s < 3600:
        m = int(s // 60)
        rem = s - m * 60
        return f"{m}분 {rem:.1f}초"
    h = int(s // 3600)
    m = int((s - h * 3600) // 60)
    return f"{h}시간 {m}분"


def execute_queue(
    state: Dict[str, Any],
    providers: Dict[str, Dict[str, Any]],
    *,
    dry_run: bool = False,
    limit: Optional[int] = None,
    start_time: Optional[float] = None,
    clock_fn: Optional[Callable[[], float]] = None,
    sleep_fn: Optional[Callable[[float], None]] = None,
    max_wait: Optional[float] = None,
    emit: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    """큐를 동시성 1로 순차 처리한다.

    전달받은 ``state`` 를 직접 갱신한다(``QuotaQueue.run(dry_run=True)`` 는
    내부에서 복사본을 넘기므로 상태 파일이 바뀌지 않는다). ``dry_run=True``
    이면 실제 대기·수면 없이 가상 시계로 시뮬레이션만 한다.
    반환값은 실행 리포트(dict).
    """
    if emit is None:
        emit = print
    if sleep_fn is None:
        sleep_fn = time.sleep
    if clock_fn is None:
        clock_fn = time.time

    now = float(start_time if start_time is not None else clock_fn())
    t0 = now
    report: Dict[str, Any] = {
        "dry_run": bool(dry_run),
        "started_at": t0,
        "ended_at": t0,
        "elapsed_seconds": 0.0,
        "jobs_done": 0,
        "jobs_rejected": 0,
        "jobs_remaining": count_jobs(state, "queued"),
        "credits": 0.0,
        "total_wait_seconds": 0.0,
        "auto_pauses": [],
        "rejected": [],
        "jobs": [],
        "stopped_reason": None,
    }

    if state.get("paused"):
        reason = state.get("pause_reason") or "사유 없음"
        emit(f"⏸ 수동 일시정지 중입니다 — {reason} (resume 후 다시 실행하세요)")
        report["stopped_reason"] = "paused"
        return report

    counters = state.setdefault("counters", {})
    counters.setdefault("jobs_completed", 0)
    counters.setdefault("auto_pauses", 0)
    counters.setdefault("credits_spent", 0.0)

    processed = 0
    waited_since_last = 0.0

    while True:
        if limit is not None and processed >= limit:
            report["stopped_reason"] = "limit"
            break
        job = next_queued_job(state)
        if job is None:
            break

        provider = job.get("provider")
        cfg = providers.get(provider)
        if cfg is None:
            # 설정에서 사라진 제공자의 작업은 실패 처리
            job["status"] = "failed"
            job["error"] = f"알 수 없는 provider: {provider}"
            emit(f"✖ #{job.get('id')} 실패 — 알 수 없는 provider '{provider}'")
            continue

        decision = check_quota(state, cfg, job, now)
        if decision.oversized:
            # 단일 작업이 하드 한도보다 큼: 창이 비어 있어도 실행할 수 없으므로 재시도·대기 없이 거부한다.
            job["status"] = "failed"
            job["error"] = decision.reason
            job["finished_at"] = now
            rejected_rec = {
                "id": int(job["id"]),
                "title": job.get("title", ""),
                "provider": cfg["name"],
                "reason": decision.reason,
                "at_offset": now - t0,
            }
            report["rejected"].append(rejected_rec)
            report["jobs_rejected"] += 1
            emit(f"✖ #{job['id']} 거부 (oversized task) — {decision.reason}")
            continue
        if not decision.allowed:
            wait = max(float(decision.wait_seconds), 1e-6)
            if max_wait is not None and not dry_run and wait > float(max_wait) + _EPS:
                state["paused"] = True
                state["pause_reason"] = (
                    f"자동 대기 {fmt_duration(wait)} 가 --max-wait({fmt_duration(max_wait)})를 초과"
                )
                state["auto_pause"] = {
                    "provider": cfg["name"],
                    "job_id": job.get("id"),
                    "reason": decision.reason,
                    "at": now,
                    "wait_seconds": wait,
                }
                emit(
                    f"⏸ AUTO-PAUSE [{cfg['name']}] {decision.reason} → 대기 {fmt_duration(wait)} "
                    f"> --max-wait({fmt_duration(max_wait)}) 라서 수동 일시정지 상태로 종료합니다"
                )
                report["stopped_reason"] = "max_wait"
                break

            pause_rec = {
                "provider": cfg["name"],
                "job_id": job.get("id"),
                "reason": decision.reason,
                "at": now,
                "wait_seconds": wait,
                "resumed_at": now + wait,
                "at_offset": now - t0,
            }
            state["auto_pause"] = pause_rec
            counters["auto_pauses"] = int(counters.get("auto_pauses", 0)) + 1
            report["auto_pauses"].append(pause_rec)
            report["total_wait_seconds"] += wait
            waited_since_last += wait
            emit(
                f"⏸ AUTO-PAUSE [{cfg['name']}] {decision.reason} → "
                f"{fmt_duration(wait)} 대기 후 재개 (t+{now - t0:.1f}s)"
            )
            if dry_run:
                now = now + wait + 1e-6
                state["auto_pause"] = None
            else:
                sleep_fn(wait + 0.01)
                now = float(clock_fn())
                state["auto_pause"] = None
            continue

        # ---------- 허용 → 실행 (동시성 1) ----------
        state["auto_pause"] = None
        cost = compute_cost(cfg, job["tokens_in"], job["tokens_out"])
        _consume_buckets(state, cfg, job, now)
        record_event(
            state,
            cfg["name"],
            now,
            requests=int(job["requests"]),
            tokens=job_total_tokens(job),
            kind="job",
            job_id=int(job["id"]),
        )

        latency = max(0.0, float(cfg.get("latency_seconds", 0.0)))
        total_tok = job_total_tokens(job)
        job["status"] = "running"
        job["started_at"] = now
        job["attempts"] = int(job.get("attempts", 0)) + 1

        job_rec: Dict[str, Any] = {
            "id": int(job["id"]),
            "title": job.get("title", ""),
            "priority": job.get("priority", "normal"),
            "provider": cfg["name"],
            "model": job.get("model", cfg.get("default_model")),
            "tokens": total_tok,
            "credits": cost["credits"],
            "usd": cost["usd"],
            "start_offset": now - t0,
            "finish_offset": now - t0 + latency,
            "waited_before_seconds": waited_since_last,
            "start_clock": _fmt_clock(now),
        }
        waited_since_last = 0.0

        emit(
            f"▶ #{job['id']} [{job['priority']}] {cfg['name']}/{job['model']} · "
            f"{fmt_int(total_tok)} tok · {cost['credits']:.4f} credits · "
            f"시작 t+{now - t0:.1f}s ({_fmt_clock(now)})"
        )

        if dry_run:
            now = now + latency
            finish_time = now
        else:
            if latency > 0:
                sleep_fn(latency)
            now = float(clock_fn())
            finish_time = now

        job["finished_at"] = finish_time
        job["status"] = "done"
        job["credits"] = cost["credits"]
        job["usd"] = cost["usd"]
        job_rec["finish_offset"] = finish_time - t0
        job_rec["finish_clock"] = _fmt_clock(finish_time)

        counters["jobs_completed"] = int(counters.get("jobs_completed", 0)) + 1
        counters["credits_spent"] = round(
            float(counters.get("credits_spent", 0.0)) + cost["credits"], 6
        )
        report["credits"] = round(report["credits"] + cost["credits"], 6)
        report["jobs_done"] += 1
        report["jobs"].append(job_rec)

        emit(
            f"✔ #{job['id']} 완료 t+{finish_time - t0:.1f}s ({_fmt_clock(finish_time)})"
        )
        processed += 1

    prune_usage(state, now)
    report["ended_at"] = now
    report["elapsed_seconds"] = max(0.0, now - t0)
    report["jobs_remaining"] = count_jobs(state, "queued")

    emit("")
    if dry_run:
        emit("=== Dry-run 시뮬레이션 요약 ===")
    else:
        emit("=== 실행 요약 ===")
    emit(
        f"완료 {report['jobs_done']}건 · 남은 대기 {report['jobs_remaining']}건 · "
        f"크레딧 {report['credits']:.4f} (모델·토큰이 같으면 결과물당 동일)"
    )
    emit(
        f"자동 일시정지 {len(report['auto_pauses'])}회 · 총 대기 "
        f"{fmt_duration(report['total_wait_seconds'])} · 경과 {fmt_duration(report['elapsed_seconds'])}"
    )
    if report["jobs_rejected"]:
        emit(
            f"거부된 작업 {report['jobs_rejected']}건 — 단일 작업이 제공자 한도보다 큽니다 "
            "(작업을 나누거나 providers.json 의 한도를 확인하세요)"
        )
    if dry_run:
        emit("※ Dry-run은 상태 파일을 변경하지 않았습니다.")
    return report


# ---------------------------------------------------------------------------
# 병렬 폭식 시뮬레이터 & cost-compare
# ---------------------------------------------------------------------------


def _hard_admit(
    events: List[Dict[str, Any]],
    limits: Dict[str, Dict[str, Optional[float]]],
    demands: Dict[str, float],
    now: float,
) -> bool:
    """병렬 폭식 모드: 제공자의 하드 한도(100%)만 본다."""
    for resource in RESOURCE_KEYS:
        demand = demands[resource]
        res_limits = limits.get(resource) or {}
        for wname, ws in WINDOWS:
            limit = res_limits.get(wname)
            if not limit:
                continue
            used = usage_sum(events, now, ws, resource)
            if used + demand > float(limit) + _EPS:
                return False
    return True


def simulate_parallel_burst(
    n_jobs: int,
    cfg: Dict[str, Any],
    tokens_in: int,
    tokens_out: int,
    *,
    parallel: int = 10,
    backoff_base: float = 2.0,
    backoff_max: float = 60.0,
    max_iterations: int = 500_000,
) -> Dict[str, Any]:
    """병렬 워커 N개가 한도 조절 없이 동시에 두드리다 429를 맞는 상황을 모사.

    * 워커는 한도 체크 없이 즉시 요청한다.
    * 제공자 롤링 윈도(분/시간/일) 하드 한도를 넘으면 429로 거부된다.
    * 429를 맞은 워커는 같은 작업을 지수 백오프(backoff_base × 2^(k-1), 최대
      backoff_max) 후 재시도한다.
    * 반환: elapsed_seconds, retries_429, iterations, jobs_done
    """
    if parallel < 1:
        raise ValueError("parallel must be >= 1")
    if n_jobs < 1:
        raise ValueError("jobs must be >= 1")

    limits = cfg.get("limits") or {}
    demands = {"requests": 1.0, "tokens": float(int(tokens_in) + int(tokens_out))}
    latency = max(0.0, float(cfg.get("latency_seconds", 0.0)))

    events: List[Dict[str, Any]] = []
    heap: List[Tuple[float, int]] = [(0.0, w) for w in range(parallel)]
    heapq.heapify(heap)
    worker_job: Dict[int, Optional[int]] = {w: None for w in range(parallel)}
    rejections: Dict[int, int] = {w: 0 for w in range(parallel)}

    next_job = 0
    jobs_done = 0
    retries_429 = 0
    admitted = 0
    max_finish = 0.0
    iterations = 0

    while jobs_done < n_jobs:
        iterations += 1
        if iterations > max_iterations:
            raise RuntimeError(
                "parallel simulation did not converge (max_iterations exceeded); "
                "한도가 너무 빡빡하거나 backoff 설정을 확인하세요"
            )
        t, w = heapq.heappop(heap)
        job_idx = worker_job.get(w)
        if job_idx is None:
            if next_job >= n_jobs:
                # 남은 워커가 없으면(모두 작업 완료 대기) 계속 진행
                if not heap:
                    break
                continue
            job_idx = next_job
            next_job += 1
            worker_job[w] = job_idx
            rejections[w] = 0

        if _hard_admit(events, limits, demands, t):
            events.append(
                {
                    "ts": float(t),
                    "requests": int(demands["requests"]),
                    "tokens": int(demands["tokens"]),
                    "kind": "job",
                    "job_id": job_idx + 1,
                }
            )
            admitted += 1
            finish = t + latency
            if finish > max_finish:
                max_finish = finish
            heapq.heappush(heap, (finish, w))
            worker_job[w] = None
            jobs_done += 1
            # 이벤트가 너무 길어지지 않게 오래된 것 정리
            if len(events) > 4000:
                cutoff = t - MAX_WINDOW
                events = [e for e in events if e["ts"] > cutoff]
        else:
            retries_429 += 1
            k = rejections.get(w, 0) + 1
            rejections[w] = k
            delay = min(float(backoff_max), float(backoff_base) * (2 ** (k - 1)))
            heapq.heappush(heap, (t + delay, w))

    return {
        "elapsed_seconds": max_finish,
        "retries_429": retries_429,
        "admitted": admitted,
        "jobs_done": jobs_done,
        "iterations": iterations,
    }


def _sequential_elapsed(
    cfg: Dict[str, Any],
    jobs: int,
    tokens_in: int,
    tokens_out: int,
    start_time: float = 0.0,
) -> Dict[str, Any]:
    """순차 조절(동시성 1 + 자동 일시정지)로 jobs 건을 처리하는 시뮬레이션."""
    state = new_state()
    for i in range(1, jobs + 1):
        state["jobs"].append(
            make_job(
                i,
                f"job-{i}",
                cfg["name"],
                cfg["default_model"],
                "normal",
                tokens_in,
                tokens_out,
                1,
                created_at=float(i),
            )
        )
    state["next_job_id"] = jobs + 1
    rep = execute_queue(
        state,
        {cfg["name"]: cfg},
        dry_run=True,
        limit=None,
        start_time=start_time,
        emit=lambda *_a, **_k: None,
    )
    return {
        "elapsed_seconds": rep["elapsed_seconds"],
        "auto_pauses": len(rep["auto_pauses"]),
        "total_wait_seconds": rep["total_wait_seconds"],
        "credits": rep["credits"],
        "jobs_done": rep["jobs_done"],
    }


def cost_compare(
    cfg: Dict[str, Any],
    *,
    jobs: int = 30,
    tokens_in: int = 1500,
    tokens_out: int = 600,
    parallel: int = 10,
    backoff_base: float = 2.0,
    backoff_max: float = 60.0,
    retry_waste: float = 1.0,
) -> Dict[str, Any]:
    """병렬 폭식 vs 순차 조절 — 결과물당 유효 크레딧 동일성 검증 + 비교 수치."""
    if jobs < 1:
        raise ValueError("jobs must be >= 1")
    if tokens_in < 0 or tokens_out < 0 or (tokens_in + tokens_out) <= 0:
        raise ValueError("tokens-in 은 0 이상, tokens-in + tokens-out 은 1 이상이어야 합니다")
    if parallel < 1:
        raise ValueError("parallel must be >= 1")
    if not (0.0 <= float(retry_waste)):
        raise ValueError("retry-waste 는 0 이상이어야 합니다")

    per_job = compute_cost(cfg, tokens_in, tokens_out)
    useful_credits = round(per_job["credits"] * jobs, 6)

    seq = _sequential_elapsed(cfg, jobs, tokens_in, tokens_out, start_time=0.0)
    par = simulate_parallel_burst(
        jobs,
        cfg,
        tokens_in,
        tokens_out,
        parallel=parallel,
        backoff_base=backoff_base,
        backoff_max=backoff_max,
    )

    in_price = float(cfg["pricing_usd_per_mtok"]["input"])
    credit_usd = float(cfg["credit_usd"])
    # 429 거부 재시도 1회당 입력 프롬프트(tokens_in)가 다시 전송/과금된다고 가정
    wasted_input_tokens = float(par["retries_429"]) * float(tokens_in) * float(retry_waste)
    wasted_usd = wasted_input_tokens * in_price / 1_000_000.0
    wasted_credits = round(wasted_usd / credit_usd, 6) if credit_usd > 0 else 0.0

    parallel_total_credits = round(useful_credits + wasted_credits, 6)
    sequential_total_credits = round(useful_credits, 6)
    seq_check_ok = abs(float(seq["credits"]) - useful_credits) < 1e-4

    par_per_deliverable_useful = round(per_job["credits"], 6)
    seq_per_deliverable_useful = round(per_job["credits"], 6)
    same_per_deliverable = abs(par_per_deliverable_useful - seq_per_deliverable_useful) < 1e-9

    def _per(total: float) -> float:
        return round(total / jobs, 6)

    result: Dict[str, Any] = {
        "provider": cfg["name"],
        "model": cfg["default_model"],
        "jobs": int(jobs),
        "tokens": {
            "input": int(tokens_in),
            "output": int(tokens_out),
            "total": int(tokens_in + tokens_out),
        },
        "pricing": {
            "input_usd_per_mtok": in_price,
            "output_usd_per_mtok": float(cfg["pricing_usd_per_mtok"]["output"]),
            "credit_usd": credit_usd,
        },
        "per_job_useful_credits": round(per_job["credits"], 6),
        "parallel": {
            "workers": int(parallel),
            "elapsed_seconds": round(float(par["elapsed_seconds"]), 3),
            "retries_429": int(par["retries_429"]),
            "wasted_input_tokens": round(wasted_input_tokens, 3),
            "wasted_credits": wasted_credits,
            "useful_credits": useful_credits,
            "total_credits": parallel_total_credits,
            "credits_per_deliverable_useful": par_per_deliverable_useful,
            "total_credits_per_deliverable": _per(parallel_total_credits),
        },
        "sequential": {
            "workers": 1,
            "elapsed_seconds": round(float(seq["elapsed_seconds"]), 3),
            "auto_pauses": int(seq["auto_pauses"]),
            "total_wait_seconds": round(float(seq["total_wait_seconds"]), 3),
            "retries_429": 0,
            "wasted_credits": 0.0,
            "useful_credits": useful_credits,
            "total_credits": sequential_total_credits,
            "credits_per_deliverable_useful": seq_per_deliverable_useful,
            "total_credits_per_deliverable": _per(sequential_total_credits),
        },
        "saved": {
            "wasted_credits": round(parallel_total_credits - sequential_total_credits, 6),
            "wasted_percent_of_parallel_total": (
                round(wasted_credits / parallel_total_credits * 100.0, 2)
                if parallel_total_credits > 0
                else 0.0
            ),
            "retries_avoided": int(par["retries_429"]),
            "extra_seconds": round(
                float(seq["elapsed_seconds"]) - float(par["elapsed_seconds"]), 3
            ),
        },
        "same_useful_credits_per_deliverable": bool(same_per_deliverable),
        "sequential_credit_identity_verified": bool(seq_check_ok),
        "assumptions": {
            "retry_waste": float(retry_waste),
            "backoff_base_seconds": float(backoff_base),
            "backoff_max_seconds": float(backoff_max),
            "note": (
                "429 거부 재시도 1회마다 입력 프롬프트(tokens_in)가 다시 전송·처리되어 "
                "입력 토큰 비용이 retry_waste 배 만큼 낭비된다고 가정합니다. "
                "제공자에 따라 429 응답은 과금되지 않을 수 있으며, 그 경우 "
                "retry-waste=0 으로 두면 낭비 크레딧은 0 으로 계산됩니다. "
                "모델과 입출력 토큰이 같으면 결과물당 '유효' 크레딧은 두 방식 모두 동일합니다."
            ),
        },
    }
    return result


def format_cost_compare(res: Dict[str, Any]) -> str:
    p = res["parallel"]
    s = res["sequential"]
    pr = res["pricing"]
    saved = res["saved"]
    lines: List[str] = []
    lines.append(
        f"=== 비용 비교: 병렬 폭식 vs 순차 조절 ({res['provider']} / {res['model']}) ==="
    )
    lines.append(
        f"작업 {res['jobs']}건 · 건당 입력 {fmt_int(res['tokens']['input'])} tok + "
        f"출력 {fmt_int(res['tokens']['output'])} tok = {fmt_int(res['tokens']['total'])} tok"
    )
    lines.append(
        f"요금(예시): 입력 ${pr['input_usd_per_mtok']:.2f}/1M · 출력 "
        f"${pr['output_usd_per_mtok']:.2f}/1M · 1 credit = ${pr['credit_usd']:g}"
    )
    lines.append("")
    lines.append("[결과물 1건당 비용]")
    lines.append(
        f"  병렬 폭식  유효 크레딧 {p['credits_per_deliverable_useful']:.4f}  |  "
        f"총 크레딧/건 {p['total_credits_per_deliverable']:.4f} "
        f"(= 유효 {p['credits_per_deliverable_useful']:.4f} + 낭비 "
        f"{p['wasted_credits'] / res['jobs']:.4f})"
    )
    lines.append(
        f"  순차 조절  유효 크레딧 {s['credits_per_deliverable_useful']:.4f}  |  "
        f"총 크레딧/건 {s['total_credits_per_deliverable']:.4f} "
        f"(= 유효 {s['credits_per_deliverable_useful']:.4f} + 낭비 0.0000)"
    )
    lines.append("")
    lines.append("[전체 수치]")
    lines.append(
        f"  {'항목':<22}{'병렬 폭식':>16}{'순차 조절':>16}"
    )
    lines.append(
        f"  {'작업자(동시성)':<22}{str(p['workers']):>16}{str(s['workers']):>16}"
    )
    lines.append(
        f"  {'완료 시간':<22}{fmt_duration(p['elapsed_seconds']):>16}"
        f"{fmt_duration(s['elapsed_seconds']):>16}"
    )
    lines.append(
        f"  {'429 재시도 횟수':<22}{fmt_int(p['retries_429']):>16}"
        f"{fmt_int(s['retries_429']):>16}"
    )
    lines.append(
        f"  {'낭비된 크레딧':<22}{p['wasted_credits']:>16.4f}{s['wasted_credits']:>16.4f}"
    )
    lines.append(
        f"  {'총 유효 크레딧':<22}{p['useful_credits']:>16.4f}{s['useful_credits']:>16.4f}"
    )
    lines.append(
        f"  {'총 크레딧 소모':<22}{p['total_credits']:>16.4f}{s['total_credits']:>16.4f}"
    )
    lines.append(
        f"  {'자동 일시정지 횟수':<22}{'—':>16}{fmt_int(s['auto_pauses']):>16}"
    )
    lines.append(
        f"  {'자동 대기 합계':<22}{'—':>16}{fmt_duration(s['total_wait_seconds']):>16}"
    )
    lines.append("")
    lines.append(
        "✅ 결과물당 유효 크레딧: 두 방식 모두 "
        f"{p['credits_per_deliverable_useful']:.4f} credits/건 → "
        + ("동일 (모델·입출력 토큰을 바꾸지 않으므로)\n"
           if res["same_useful_credits_per_deliverable"]
           else "다름 ⚠️\n")
    )
    lines.append(
        f"♻️ 429 재시도 낭비 절약: {p['wasted_credits']:.4f} credits "
        f"(병렬 총 크레딧의 {saved['wasted_percent_of_parallel_total']:.1f}%) · "
        f"재시도 {fmt_int(saved['retries_avoided'])}회 → 0회"
    )
    extra = saved["extra_seconds"]
    if extra >= 0:
        lines.append(
            f"⏱️  완료 시간: 병렬 {fmt_duration(p['elapsed_seconds'])} → 순차 "
            f"{fmt_duration(s['elapsed_seconds'])} ({fmt_duration(extra)} 더 느림 — 일부러 속도를 조절한 대가)"
        )
    else:
        lines.append(
            f"⏱️  완료 시간: 병렬 {fmt_duration(p['elapsed_seconds'])} → 순차 "
            f"{fmt_duration(s['elapsed_seconds'])} ({fmt_duration(-extra)} 더 빠름 — "
            "429 백오프로 인한 지연까지 줄었음)"
        )
    lines.append("")
    lines.append("※ 가정: " + res["assumptions"]["note"])
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 상태 리포트 (status)
# ---------------------------------------------------------------------------


def build_status(queue: "QuotaQueue", now: Optional[float] = None) -> Dict[str, Any]:
    st = queue.state
    if now is None:
        now = time.time()
    jobs = st.get("jobs") or []
    counts: Dict[str, int] = {}
    for j in jobs:
        status = j.get("status", "unknown")
        counts[status] = counts.get(status, 0) + 1

    names: List[str] = []
    for j in jobs:
        name = j.get("provider")
        if name and name not in names:
            names.append(name)
    for name in (st.get("usage") or {}).keys():
        if name not in names:
            names.append(name)

    providers_usage: Dict[str, Any] = {}
    for name in names:
        cfg = queue.providers.get(name)
        if cfg is None:
            continue
        events = (st.get("usage") or {}).get(name, [])
        entry: Dict[str, Any] = {
            "provider": name,
            "label": cfg.get("label", name),
            "threshold": cfg["pause_threshold"],
            "usage": {},
        }
        for resource in RESOURCE_KEYS:
            entry["usage"][resource] = {}
            for wname, ws in WINDOWS:
                used = usage_sum(events, now, ws, resource)
                limit = (cfg["limits"].get(resource) or {}).get(wname)
                pct = (used / limit * 100.0) if limit else None
                entry["usage"][resource][wname] = {
                    "used": used,
                    "limit": limit,
                    "percent": round(pct, 2) if pct is not None else None,
                }
        providers_usage[name] = entry

    return {
        "state_path": str(queue.state_path),
        "providers_path": str(queue.providers_path),
        "paused": bool(st.get("paused", False)),
        "pause_reason": st.get("pause_reason"),
        "auto_pause": st.get("auto_pause"),
        "counts": counts,
        "jobs": jobs,
        "providers": providers_usage,
        "counters": st.get("counters", {}),
        "checked_at": now,
    }


def format_status(status: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("=== ai-quota-queue 상태 ===")
    if status["paused"]:
        state_line = f"⏸ 수동 일시정지 — {status.get('pause_reason') or '사유 없음'}"
    elif status.get("auto_pause"):
        ap = status["auto_pause"]
        state_line = (
            f"⏸ 자동 일시정지 대기 [{ap.get('provider')}] {ap.get('reason', '')} "
            f"({fmt_duration(ap.get('wait_seconds', 0.0))})"
        )
    else:
        state_line = "▶ 실행 가능 (run 대기)"
    lines.append(f"상태: {state_line}")

    counts = status.get("counts") or {}
    if counts:
        counts_txt = " · ".join(f"{k} {v}" for k, v in sorted(counts.items()))
    else:
        counts_txt = "없음"
    lines.append(f"작업: {counts_txt}")

    jobs = sorted(status.get("jobs") or [], key=lambda j: int(j.get("id", 0)))
    if jobs:
        for j in jobs:
            tok = job_total_tokens(j)
            credits = (
                f"{float(j['credits']):.4f} cr" if j.get("credits") is not None else "-"
            )
            lines.append(
                f"  #{j.get('id'):>3} [{str(j.get('priority', 'normal')):<6}] "
                f"{j.get('provider')}/{j.get('model')}  "
                f"{fmt_int(tok)} tok  {str(j.get('status')):<6}  {credits:<12} "
                f"{j.get('title', '')}"
            )
            if j.get("status") == "failed" and j.get("error"):
                lines.append(f"        ✖ {j.get('error')}")
    else:
        lines.append("  (등록된 작업 없음)")

    providers = status.get("providers") or {}
    if providers:
        lines.append("")
        lines.append("제공자 한도 사용량 (현재 롤링 윈도 기준):")
        for name, entry in providers.items():
            th = entry.get("threshold", 0.85)
            for resource in RESOURCE_KEYS:
                parts = []
                for wname, _ in WINDOWS:
                    u = entry["usage"][resource][wname]
                    used = fmt_int(u["used"])
                    if u["limit"]:
                        pct = u["percent"] or 0.0
                        flag = " ⚠️" if pct >= th * 100 else ""
                        parts.append(
                            f"{WINDOW_LABEL_KO[wname]} {used}/{fmt_int(u['limit'])} ({pct:.0f}%{flag})"
                        )
                    else:
                        parts.append(f"{WINDOW_LABEL_KO[wname]} {used}/∞")
                label = f"  {name:<10} {RESOURCE_LABEL_KO[resource]}: "
                lines.append(label + " · ".join(parts))
    lines.append("")
    lines.append(f"상태 파일: {status.get('state_path')}")
    lines.append(f"제공자 설정: {status.get('providers_path')}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# QuotaQueue 파사드
# ---------------------------------------------------------------------------


class QuotaQueue:
    """상태 파일 + 제공자 설정을 묶어 enqueue / run / pause / … 를 제공한다."""

    def __init__(
        self,
        state_path: Optional[Path],
        providers_path: Optional[Path] = None,
        *,
        providers: Optional[Dict[str, Dict[str, Any]]] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.state_path: Optional[Path] = Path(state_path) if state_path else None
        if providers_path is None and self.state_path is not None:
            providers_path = self.state_path.parent / "providers.json"
        self.providers_path: Optional[Path] = (
            Path(providers_path) if providers_path else None
        )
        self.clock = clock
        if providers is not None:
            self.providers = providers
        else:
            self.providers = load_providers(self.providers_path)
        self.state = load_state(self.state_path)

    # ---- 저장 ----
    def save(self) -> None:
        save_state(self.state_path, self.state)

    # ---- enqueue ----
    def enqueue(
        self,
        title: str,
        *,
        provider: str = "openai",
        model: Optional[str] = None,
        priority: str = "normal",
        tokens_in: int = 1200,
        tokens_out: int = 400,
        requests: int = 1,
    ) -> Dict[str, Any]:
        if provider not in self.providers:
            known = ", ".join(sorted(self.providers))
            raise ValueError(f"알 수 없는 provider '{provider}'. 사용 가능: {known}")
        if priority not in PRIORITIES:
            raise ValueError(
                f"priority 는 {', '.join(PRIORITY_ORDER)} 중 하나여야 합니다 (받음: {priority!r})"
            )
        if not isinstance(title, str) or not title.strip():
            raise ValueError("작업 제목(title)이 비어 있습니다")
        for label, val in (("tokens-in", tokens_in), ("tokens-out", tokens_out)):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValueError(f"{label} 은 0 이상 정수여야 합니다 (받음: {val!r})")
        if tokens_in + tokens_out <= 0:
            raise ValueError("tokens-in + tokens-out 은 1 이상이어야 합니다")
        if isinstance(requests, bool) or not isinstance(requests, int) or requests < 1:
            raise ValueError(f"requests 는 1 이상 정수여야 합니다 (받음: {requests!r})")

        cfg = self.providers[provider]
        job_id = int(self.state.get("next_job_id", 1))
        self.state["next_job_id"] = job_id + 1
        job = make_job(
            job_id,
            title.strip(),
            provider,
            model or cfg["default_model"],
            priority,
            tokens_in,
            tokens_out,
            requests,
            created_at=float(self.clock()),
        )
        self.state.setdefault("jobs", []).append(job)
        self.save()
        return job

    # ---- pause / resume / reset ----
    def pause(self, reason: str = "") -> None:
        self.state["paused"] = True
        self.state["pause_reason"] = reason or "사용자가 수동 일시정지"
        self.save()

    def resume(self) -> None:
        self.state["paused"] = False
        self.state["pause_reason"] = None
        self.state["auto_pause"] = None
        self.save()

    def reset(self) -> None:
        """작업·사용량·버킷·카운터·일시정지를 모두 초기화 (providers.json 유지)."""
        fresh = new_state()
        fresh["version"] = STATE_VERSION
        self.state = fresh
        self.save()

    # ---- run ----
    def run(
        self,
        *,
        dry_run: bool = False,
        limit: Optional[int] = None,
        max_wait: Optional[float] = None,
        emit: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        if emit is None:
            emit = print
        if dry_run:
            work = copy.deepcopy(self.state)
            return execute_queue(
                work,
                self.providers,
                dry_run=True,
                limit=limit,
                start_time=float(self.clock()),
                emit=emit,
            )
        report = execute_queue(
            self.state,
            self.providers,
            dry_run=False,
            limit=limit,
            start_time=float(self.clock()),
            clock_fn=self.clock,
            sleep_fn=time.sleep,
            max_wait=max_wait,
            emit=emit,
        )
        self.save()
        return report

    # ---- status ----
    def status(self) -> Dict[str, Any]:
        return build_status(self, now=float(self.clock()))

    # ---- cost-compare ----
    def cost_compare(
        self,
        *,
        provider: str = "google",
        jobs: int = 30,
        tokens_in: int = 1500,
        tokens_out: int = 600,
        parallel: int = 10,
        backoff_base: float = 2.0,
        backoff_max: float = 60.0,
        retry_waste: float = 1.0,
    ) -> Dict[str, Any]:
        if provider not in self.providers:
            known = ", ".join(sorted(self.providers))
            raise ValueError(f"알 수 없는 provider '{provider}'. 사용 가능: {known}")
        return cost_compare(
            self.providers[provider],
            jobs=jobs,
            tokens_in=tokens_in,
            tokens_out=tokens_out,
            parallel=parallel,
            backoff_base=backoff_base,
            backoff_max=backoff_max,
            retry_waste=retry_waste,
        )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _add_global_paths(parser: argparse.ArgumentParser, *, suppress: bool) -> None:
    if suppress:
        parser.add_argument("--state", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
        parser.add_argument("--providers", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
    else:
        parser.add_argument(
            "--state",
            metavar="PATH",
            default=os.environ.get(ENV_STATE) or str(DEFAULT_STATE_PATH),
            help=f"상태 JSON 경로 (기본: {DEFAULT_STATE_PATH} · 환경변수 {ENV_STATE})",
        )
        parser.add_argument(
            "--providers",
            metavar="PATH",
            default=os.environ.get(ENV_PROVIDERS) or None,
            help="providers.json 경로 (기본: 상태 파일과 같은 폴더의 providers.json)",
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ai-quota-queue",
        description=(
            "AI 할당량 폭식 방지 · 순차 실행 큐 스케줄러 — 토큰 버킷 + 롤링 윈도로 "
            "한도 임박 시 자동 일시정지하고 동시성 1로 순차 실행합니다. "
            "모델·토큰이 같으면 결과물당 유효 크레딧은 동일하고 429 재시도 낭비만 0이 됩니다."
        ),
        epilog="예) python3 ai_quota_queue.py enqueue '보고서 요약' --provider openai --priority high",
    )
    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {__version__}"
    )
    _add_global_paths(parser, suppress=False)

    common = argparse.ArgumentParser(add_help=False)
    _add_global_paths(common, suppress=True)

    sub = parser.add_subparsers(dest="command", metavar="<command>")
    sub.required = True

    # enqueue
    p = sub.add_parser(
        "enqueue", parents=[common], help="작업을 큐에 등록 (우선순위 · 예상 토큰)"
    )
    p.add_argument("title", nargs="+", help="작업 제목/설명 (공백 포함 가능)")
    p.add_argument("-p", "--provider", default="openai", help="제공자 이름 (기본: openai)")
    p.add_argument("-m", "--model", default=None, help="모델 이름 (기본: provider 의 default_model)")
    p.add_argument(
        "--priority",
        choices=PRIORITY_ORDER,
        default="normal",
        help="우선순위 high / normal / low (기본: normal)",
    )
    p.add_argument("--tokens-in", type=int, default=1200, help="예상 입력 토큰 (기본: 1200)")
    p.add_argument("--tokens-out", type=int, default=400, help="예상 출력 토큰 (기본: 400)")
    p.add_argument("--requests", type=int, default=1, help="예상 API 요청 수 (기본: 1)")
    p.add_argument("--json", action="store_true", help="결과를 JSON 으로 출력")

    # status
    p = sub.add_parser("status", parents=[common], help="큐 · 한도 · 사용량 현황")
    p.add_argument("--json", action="store_true", help="결과를 JSON 으로 출력")

    # run
    p = sub.add_parser("run", parents=[common], help="큐를 순차 실행 (--dry-run 가상 시뮬레이션)")
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="가상 시계로 시뮬레이션만 수행하고 상태 파일은 변경하지 않음",
    )
    p.add_argument("--limit", type=int, default=None, help="이번 실행에서 처리할 최대 작업 수")
    p.add_argument(
        "--max-wait",
        type=float,
        default=None,
        help="실제 실행 시 자동 일시정지 대기가 이 초를 넘으면 수동 일시정지로 멈추고 종료",
    )
    p.add_argument("--json", action="store_true", help="리포트를 JSON 으로 출력 (진행 로그는 stderr)")

    # pause
    p = sub.add_parser("pause", parents=[common], help="수동 일시정지 (run 차단)")
    p.add_argument("reason", nargs="*", help="일시정지 사유 (선택)")
    p.add_argument("--json", action="store_true", help="결과를 JSON 으로 출력")

    # resume
    p = sub.add_parser("resume", parents=[common], help="일시정지(수동/자동) 해제")
    p.add_argument("--json", action="store_true", help="결과를 JSON 으로 출력")

    # cost-compare
    p = sub.add_parser(
        "cost-compare",
        parents=[common],
        help="병렬 폭식 vs 순차 조절 — 결과물당 유효 크레딧 동일성 · 낭비 재시도 비교",
    )
    p.add_argument("-p", "--provider", default="google", help="비교할 provider (기본: google)")
    p.add_argument("--jobs", type=int, default=30, help="작업 수 (기본: 30)")
    p.add_argument("--tokens-in", type=int, default=1500, help="건당 입력 토큰 (기본: 1500)")
    p.add_argument("--tokens-out", type=int, default=600, help="건당 출력 토큰 (기본: 600)")
    p.add_argument("--parallel", type=int, default=10, help="병렬 워커 수 (기본: 10)")
    p.add_argument("--backoff", type=float, default=2.0, help="429 지수 백오프 시작 초 (기본: 2.0)")
    p.add_argument("--backoff-max", type=float, default=60.0, help="429 백오프 최대 초 (기본: 60)")
    p.add_argument(
        "--retry-waste",
        type=float,
        default=1.0,
        help="429 재시도 1회당 낭비되는 입력 토큰 비율 (기본 1.0 = 전액 · 0 = 과금 안 됨 가정)",
    )
    p.add_argument("--json", action="store_true", help="결과를 JSON 으로 출력")

    # reset
    p = sub.add_parser("reset", parents=[common], help="작업 · 사용량 · 카운터 초기화")
    p.add_argument("--json", action="store_true", help="결과를 JSON 으로 출력")

    return parser


def _open_queue(args: argparse.Namespace) -> QuotaQueue:
    state_path = Path(args.state).expanduser() if args.state else None
    providers_path = Path(args.providers).expanduser() if args.providers else None
    return QuotaQueue(state_path, providers_path)


def _emit_json(data: Any) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    cmd = args.command
    try:
        if cmd == "cost-compare":
            # cost-compare 는 상태 파일 없이도 동작한다 (providers 설정만 필요)
            queue = _open_queue(args)
            res = queue.cost_compare(
                provider=args.provider,
                jobs=args.jobs,
                tokens_in=args.tokens_in,
                tokens_out=args.tokens_out,
                parallel=args.parallel,
                backoff_base=args.backoff,
                backoff_max=args.backoff_max,
                retry_waste=args.retry_waste,
            )
            if args.json:
                _emit_json(res)
            else:
                print(format_cost_compare(res))
            return 0

        queue = _open_queue(args)

        if cmd == "enqueue":
            job = queue.enqueue(
                " ".join(args.title),
                provider=args.provider,
                model=args.model,
                priority=args.priority,
                tokens_in=args.tokens_in,
                tokens_out=args.tokens_out,
                requests=args.requests,
            )
            if args.json:
                _emit_json(job)
            else:
                print(
                    f"➕ #{job['id']} 등록 — [{job['priority']}] {job['provider']}/{job['model']} · "
                    f"{fmt_int(job_total_tokens(job))} tok · {job['title']}"
                )
            return 0

        if cmd == "status":
            st = queue.status()
            if args.json:
                _emit_json(st)
            else:
                print(format_status(st))
            return 0

        if cmd == "run":
            if args.limit is not None and args.limit < 0:
                raise ValueError("--limit 은 0 이상이어야 합니다")
            if args.json:
                emit = lambda line: print(line, file=sys.stderr)
            else:
                emit = print
            report = queue.run(
                dry_run=bool(args.dry_run),
                limit=args.limit,
                max_wait=args.max_wait,
                emit=emit,
            )
            if args.json:
                _emit_json(report)
            return 0

        if cmd == "pause":
            reason = " ".join(args.reason).strip()
            queue.pause(reason)
            if args.json:
                _emit_json({"paused": True, "pause_reason": queue.state.get("pause_reason")})
            else:
                print(f"⏸ 일시정지 — {queue.state.get('pause_reason')}")
            return 0

        if cmd == "resume":
            queue.resume()
            if args.json:
                _emit_json({"paused": False})
            else:
                print("▶ 일시정지 해제 — 이제 run 으로 실행할 수 있습니다")
            return 0

        if cmd == "reset":
            queue.reset()
            if args.json:
                _emit_json({"reset": True, "state_path": str(queue.state_path)})
            else:
                print(
                    "🧹 초기화 완료 — 작업·사용량·버킷·카운터를 비웠습니다 "
                    f"(providers 설정 유지: {queue.providers_path})"
                )
            return 0

        parser.error(f"알 수 없는 명령: {cmd}")
        return 2
    except ValueError as exc:
        print(f"오류: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\n중단됨 — 큐 상태는 마지막 저장 시점 그대로입니다.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())

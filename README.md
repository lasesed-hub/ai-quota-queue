# 🐙 ai-quota-queue

**여러 AI를 병렬로 두드려 할당량을 한꺼번에 태우지 않도록 — 토큰 버킷 + 롤링 윈도로 한도 임박 시 자동 일시정지(Pause) → 동시성 1 순차 실행(Sequential)을 해 주는 무의존성 CLI 큐 스케줄러**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-3776AB?logo=python&logoColor=white)](#-기술-스택)
[![Dependencies: 0](https://img.shields.io/badge/dependencies-0-brightgreen.svg)](#-기술-스택)
[![Tests: 75 passing](https://img.shields.io/badge/tests-75%20passing-success.svg)](#-테스트)

*A zero-dependency CLI queue scheduler that stops parallel AI calls from burning through your quota — it auto-pauses near the limit, then runs jobs sequentially (concurrency = 1).*

**핵심 3줄 · Key features**
- 우선순위 작업 큐 — 예상 입력/출력 토큰·요청 수를 등록하면 `high → normal → low` 순으로 처리
- 분/시간/일 롤링 윈도 + 토큰 버킷 — 한도 임박 시 자동 일시정지 → 한도 회복 후 동시성 1 순차 실행
- `cost-compare` — 병렬 폭식(429 재시도 낭비)과 순차 조절을 같은 조건에서 시뮬레이션해 결과물당 유효 크레딧 동일성 검증

**복붙 퀵스타트 · Quick start (30초)**
```bash
git clone https://github.com/lasesed-hub/ai-quota-queue.git && cd ai-quota-queue
python3 ai_quota_queue.py enqueue "demo job" --provider openai --tokens-in 1500 --tokens-out 600
python3 ai_quota_queue.py run --dry-run   # 상태 파일 변경 없이 시뮬레이션 → 실제 실행: run
```

---

## 한눈에 보기 (한국어)

**ai-quota-queue** 는 ChatGPT · Claude · Gemini · Ollama 같은 여러 AI 서비스를 함께 쓰는 사람을 위한 **단일 파일 CLI(`ai_quota_queue.py`) 큐 스케줄러**입니다.
Python 3.9+ 표준 라이브러리만으로 동작하며 외부 의존성·서버·계정·API 키가 **전혀 없습니다**.

- 🧾 **우선순위 작업 큐**: 작업 제목과 **예상 입력/출력 토큰 · 요청 수**를 등록하면 `high → normal → low` 우선순위(같으면 먼저 들어온 순)로 순서를 정합니다.
- ⏸ **자동 일시정지(Pause) → 순차 실행(Sequential)**: 제공자별 **분당/시간당/일일** 요청·토큰 사용량이 한도의 `pause_threshold`(기본 85%)에 닿기 전이면 작업을 시작하지 않고 **자동 일시정지**한 뒤, 한도가 풀리는 시각까지 기다렸다가 **동시성 1**로 하나씩 실행합니다.
- 🪣 **토큰 버킷 + 롤링 윈도 이중 검사**: 분당 리필 속도를 조절하는 토큰 버킷으로 요청을 부드럽게 페이싱하고, 분/시간/일 롤링 윈도 합계로 초과를 엄격히 막습니다.
- 🔬 **결과물당 유효 크레딧 동일성 검증 (`cost-compare`)**: 병렬 폭식(429 재시도 오버헤드 포함)과 순차 조절을 같은 조건에서 시뮬레이션해 — **모델과 입출력 토큰이 같으므로 결과물당 '유효' 크레딧은 동일**하고, **429 재시도로 낭비되던 크레딧만 0**이 되는 것을 실제 수치로 출력합니다.
- 🖥 **CLI + Dry-run 시뮬레이터**: `enqueue` · `status` · `run --dry-run` · `pause` · `resume` · `cost-compare` · `reset` (전부 `--json` 출력 지원)
- 🔒 **100% 로컬**: 네트워크 요청·텔레메트리 없음. 상태는 기본적으로 `~/.ai-quota-queue/state.json` 에만 저장됩니다.

> **중요(정직 고지)**: 이 도구는 AI API를 직접 호출하지 않습니다. "언제 무엇을 어떤 순서로 얼마나 쓸지"를 정하고 사용량을 기록하는 **스케줄러·원장(ledger)** 이며, `run` 은 큐를 순차 소비하며 예상 토큰 사용량을 원장에 적습니다. 실제 호출은 같은 큐 상태를 읽어 여러분의 스크립트·에이전트가 실행하세요.

### At a glance (English)

**ai-quota-queue** is a zero-dependency, single-file **Python 3 CLI queue scheduler (`ai_quota_queue.py`)** for people who juggle multiple AI providers (OpenAI, Anthropic, Google Gemini, Ollama, …). Register jobs with a priority (`high`/`normal`/`low`) and estimated input/output tokens, then let the scheduler run them **sequentially (concurrency = 1)**: whenever a provider's rolling **per-minute / per-hour / per-day** request or token usage would reach the configured `pause_threshold` (default 85%), the queue **auto-pauses** and waits until the quota window frees up. A token bucket smooths per-minute pacing on top of the sliding-window guard.

The **`cost-compare`** command simulates a *parallel burst* (with 429 retry overhead) against *sequential throttling* on identical model/token inputs: it prints the same **useful credits per deliverable** (unchanged model + input/output tokens) and shows the **wasted retry credits dropping to zero**. Everything is local JSON under `~/.ai-quota-queue/`; no network calls, no API keys, no accounts.

---

## 🤔 왜 필요한가요?

여러 AI에게 한꺼번에 일을 던지면 이런 일이 생깁니다.

1. **할당량 폭식**: 8개 워커가 동시에 호출하면 분당 한도를 몇 초 만에 태우고, 남은 시간 동안 아무것도 못 합니다.
2. **429 재시도 폭풍**: 한도를 넘긴 요청은 `429 Too Many Requests` 로 거부되고, 클라이언트는 곧바로 같은 프롬프트를 다시 보냅니다. 다시 보낸 프롬프트는 입력 토큰을 또 소모하고, 지수 백오프 대기로 전체 완료 시간도 늘어납니다.
3. **우선순위 없음**: 급한 작업과 안 급한 작업이 같은 속도로 섞여, 중요한 작업이 한도 때문에 오히려 밀립니다.

핵심은 이렇습니다.

> **속도(동시성·RPM)를 늦춰도 모델과 입출력 토큰이 그대로라면 결과물 하나를 만드는 데 드는 유효 크레딧은 똑같습니다.**
> 늦게 돌려서 아끼는 것은 "결과물 가격"이 아니라 **429 재시도로 버려지는 낭비 크레딧과 대기 시간**입니다.
> ai-quota-queue 는 이 절약을 **일시정지 → 순차 실행**으로 자동화합니다.

---

## ⚙️ 동작 원리

```
 enqueue (priority · tokens_in · tokens_out · requests)
        │
        ▼
 ┌─────────────────────────────────────────────┐
 │  상태 JSON (~/.ai-quota-queue/state.json)    │
 │   jobs · usage(롤링 윈도 이벤트) · buckets   │
 └─────────────────────────────────────────────┘
        │  run (동시성 1)
        ▼
  다음 작업 선택 (high → normal → low, FIFO)
        │
        ▼
  check_quota ──┬─ ① 롤링 윈도(분/시간/일) 요청·토큰:
        │       │     used + demand > limit × threshold(85%) → 차단
        │       └─ ② 분당 토큰 버킷(리필 페이싱):
        │             잔여 < 필요 → 차단
        │
        ├─ 차단 → ⏸ AUTO-PAUSE (최대 대기 시간 계산) → 대기 → 재개
        │
        └─ 허용 → ▶ 작업 실행(1건) → 사용량 이벤트 기록 → ✔ 완료 → 다음 작업
```

1. **작업 등록(`enqueue`)**: 제목과 예상 비용(`--tokens-in`, `--tokens-out`, `--requests`)·우선순위를 저장합니다.
2. **토큰 버킷(분당 페이싱)**: 제공자마다 요청·토큰용 버킷을 둡니다. 버킷 용량은 `분당 한도 × pause_threshold × 0.25`, 충전 속도는 `분당 한도 × pause_threshold / 60초` 입니다. 작업이 필요로 하는 양보다 버킷이 비면 그만큼 기다립니다.
3. **롤링 윈도(분=60초 · 시간=3600초 · 일=86400초)**: 최근 윈도 안의 사용량 합계를 이벤트 원장으로 계산합니다. `사용량 + 이번 작업 > 한도 × pause_threshold` 이면 가장 먼저 만료될 이벤트가 윈도를 빠져나갈 때까지의 시간을 계산해 **AUTO-PAUSE** 합니다.
   - **oversized task 는 기다리지 않고 거부**: 작업 1건의 요청 수/토큰 수가 어느 하드 한도(분/시간/일)라도 **한도 자체보다 크면**(`작업 비용 > limit`) 윈도가 비어 있어도 그 작업은 한도 안에 들어갈 수 없습니다. 이 경우 대기시키지 않고 즉시 `failed` 로 표시하고 사유(`oversized task — 실행 거부: tokens/minute 9,000 > 한도 5,000 …`)를 `error` 와 실행 리포트의 `rejected`/`jobs_rejected` 에 기록한 뒤 다음 작업으로 넘어갑니다. 해결책은 **작업을 나누거나** `providers.json` 의 한도를 실제 플랜에 맞게 올리는 것입니다.
4. **동시성 1**: 작업은 한 번에 하나만 실행됩니다. 다음 작업은 이전 작업이 끝난 시각(`finished_at`) 이후에만 시작합니다.
5. **비용 불변식**: 크레딧은 `입력 토큰 × 입력 단가 + 출력 토큰 × 출력 단가` 로만 계산됩니다. 대기·순서·속도는 이 값을 바꾸지 않습니다.

---

## 🚀 빠른 시작 (30초)

```bash
# 1) 받기 (설치 과정 없음 — Python 3.9+ 만 있으면 끝)
git clone https://github.com/lasesed-hub/ai-quota-queue.git
cd ai-quota-queue

# 2) 작업 등록
python3 ai_quota_queue.py enqueue "주간 보고서 초안 작성" --provider openai --priority high --tokens-in 1500 --tokens-out 600
python3 ai_quota_queue.py enqueue "긴 계약서 요약 A"      --provider openai --priority high --tokens-in 30000 --tokens-out 4000
python3 ai_quota_queue.py enqueue "고객 문의 20건 분류"    --provider google --priority low  --tokens-in 800   --tokens-out 200 --requests 20

# 3) 현황 보기
python3 ai_quota_queue.py status

# 4) 가상 시계로 먼저 시뮬레이션 (상태 파일은 그대로)
python3 ai_quota_queue.py run --dry-run

# 5) 실제로 순차 실행 (한도 임박 시 자동 일시정지 · 대기 · 재개)
python3 ai_quota_queue.py run

# 6) 병렬 폭식 vs 순차 조절 — 결과물당 크레딧 동일성 · 429 낭비 비교
python3 ai_quota_queue.py cost-compare
```

> 첫 실행 시 상태 파일(`~/.ai-quota-queue/state.json`)과 `providers.json` 이 자동 생성됩니다. `init` 같은 준비 명령은 필요 없습니다.
> 다른 경로를 쓰려면 `--state /path/state.json --providers /path/providers.json` (전역 옵션, 서브커맨드 앞뒤 모두 가능) 또는 환경변수 `AI_QUOTA_QUEUE_STATE` · `AI_QUOTA_QUEUE_PROVIDERS` 를 사용하세요.

---

## 🧾 명령어 레퍼런스

`python3 ai_quota_queue.py <command> [options]` · 모든 명령에 `--json` 을 붙이면 기계가 읽기 좋은 JSON 이 출력됩니다.

| 명령 | 하는 일 | 주요 옵션 |
|---|---|---|
| `enqueue <제목...>` | 작업을 큐에 등록 | `-p/--provider`(기본 `openai`) · `-m/--model` · `--priority high\|normal\|low` · `--tokens-in`(1200) · `--tokens-out`(400) · `--requests`(1) |
| `status` | 큐 상태 · 작업 목록 · 제공자별 분/시/일 사용량과 한도 | `--json` |
| `run` | 큐를 동시성 1로 순차 실행 (자동 일시정지·대기 포함) | `--dry-run` · `--limit N` · `--max-wait 초` · `--json` |
| `run --dry-run` | **가상 시계** 시뮬레이션 — 타임라인·자동 일시정지·완료 시간을 보여주고 **상태 파일은 변경하지 않음** | `--limit N` · `--json` |
| `pause [사유...]` | 수동 일시정지 (`run` 차단) | `--json` |
| `resume` | 일시정지(수동·자동) 해제 | `--json` |
| `cost-compare` | 병렬 폭식 vs 순차 조절 비용·시간·429 비교 | `-p/--provider`(기본 `google`) · `--jobs`(30) · `--tokens-in`(1500) · `--tokens-out`(600) · `--parallel`(10) · `--backoff`(2.0) · `--backoff-max`(60) · `--retry-waste`(1.0) · `--json` |
| `reset` | 작업 · 사용량 · 버킷 · 카운터 · 일시정지 초기화 (`providers.json` 유지) | `--json` |

- `--max-wait 초`(실제 `run` 전용): 계산된 자동 대기가 이 값을 넘으면 몇 시간이고 잠들지 않고 **수동 일시정지 상태로 저장 후 종료**합니다. cron 등에서 "한도 대기만 하고 나중에 다시 실행"하고 싶을 때 유용합니다.
- 종료 코드: `0` 성공 · `2` 설정/인자 오류 · `130` 키보드 인터럽트.

---

## 📊 실제 출력 예시

### `status`

```text
=== ai-quota-queue 상태 ===
상태: ▶ 실행 가능 (run 대기)
작업: queued 4
  #  1 [high  ] openai/gpt-4o-mini  2,100 tok  queued  -            주간 보고서 초안 작성
  #  2 [normal] google/gemini-2.0-flash  1,000 tok  queued  -            고객 문의 20건 분류
  #  3 [high  ] openai/gpt-4o-mini  34,000 tok  queued  -            긴 계약서 요약 A
  #  4 [high  ] openai/gpt-4o-mini  34,000 tok  queued  -            긴 계약서 요약 B

제공자 한도 사용량 (현재 롤링 윈도 기준):
  openai     요청: 분 0/30 (0%) · 시 0/600 (0%) · 일 0/3,000 (0%)
  openai     토큰: 분 0/60,000 (0%) · 시 0/1,000,000 (0%) · 일 0/10,000,000 (0%)
  google     요청: 분 0/15 (0%) · 시 0/300 (0%) · 일 0/1,000 (0%)
  google     토큰: 분 0/60,000 (0%) · 시 0/600,000 (0%) · 일 0/3,000,000 (0%)

상태 파일: ~/.ai-quota-queue/state.json
제공자 설정: ~/.ai-quota-queue/providers.json
```

### `run --dry-run` — 자동 일시정지 → 순차 실행

34,000 토큰짜리 긴 계약서 작업 두 건을 연달아 넣으면, 두 번째는 분당 토큰 한도(60,000 × 85% = 51,000)에 닿기 직전에 **자동 일시정지**되고 창이 풀린 뒤 재개됩니다. 우선순위 `high` 작업이 `normal` 작업보다 먼저 실행되는 것도 보입니다.

```text
▶ #1 [high] openai/gpt-4o-mini · 2,100 tok · 0.5850 credits · 시작 t+0.0s (02:29:33)
✔ #1 완료 t+6.0s (02:29:39)
▶ #3 [high] openai/gpt-4o-mini · 34,000 tok · 6.9000 credits · 시작 t+6.0s (02:29:39)
✔ #3 완료 t+12.0s (02:29:45)
⏸ AUTO-PAUSE [openai] tokens/minute 한도 임박: 36,100+34,000 > 51,000.0 (한도 60,000의 85%) · tokens/minute 버킷 여유 부족: 잔여 5,100.00 < 필요 12,750.00 → 54.0초 대기 후 재개 (t+12.0s)
▶ #4 [high] openai/gpt-4o-mini · 34,000 tok · 6.9000 credits · 시작 t+66.0s (02:30:39)
✔ #4 완료 t+72.0s (02:30:45)
▶ #2 [normal] google/gemini-2.0-flash · 1,000 tok · 0.1600 credits · 시작 t+72.0s (02:30:45)
✔ #2 완료 t+74.0s (02:30:47)

=== Dry-run 시뮬레이션 요약 ===
완료 4건 · 남은 대기 0건 · 크레딧 14.5450 (모델·토큰이 같으면 결과물당 동일)
자동 일시정지 1회 · 총 대기 54.0초 · 경과 1분 14.0초
※ Dry-run은 상태 파일을 변경하지 않았습니다.
```

### `cost-compare` — 결과물당 유효 크레딧은 동일, 낭비 재시도만 0

```text
=== 비용 비교: 병렬 폭식 vs 순차 조절 (google / gemini-2.0-flash) ===
작업 30건 · 건당 입력 1,500 tok + 출력 600 tok = 2,100 tok
요금(예시): 입력 $0.10/1M · 출력 $0.40/1M · 1 credit = $0.001

[결과물 1건당 비용]
  병렬 폭식  유효 크레딧 0.3900  |  총 크레딧/건 0.6400 (= 유효 0.3900 + 낭비 0.2500)
  순차 조절  유효 크레딧 0.3900  |  총 크레딧/건 0.3900 (= 유효 0.3900 + 낭비 0.0000)

[전체 수치]
  항목                               병렬 폭식           순차 조절
  작업자(동시성)                            10               1
  완료 시간                          1분 8.0초        2분 15.2초
  429 재시도 횟수                          50               0
  낭비된 크레딧                         7.5000          0.0000
  총 유효 크레딧                       11.7000         11.7000
  총 크레딧 소모                       19.2000         11.7000
  자동 일시정지 횟수                           —              20
  자동 대기 합계                             —        1분 15.2초

✅ 결과물당 유효 크레딧: 두 방식 모두 0.3900 credits/건 → 동일 (모델·입출력 토큰을 바꾸지 않으므로)

♻️ 429 재시도 낭비 절약: 7.5000 credits (병렬 총 크레딧의 39.1%) · 재시도 50회 → 0회
⏱️  완료 시간: 병렬 1분 8.0초 → 순차 2분 15.2초 (1분 7.2초 더 느림 — 일부러 속도를 조절한 대가)

※ 가정: 429 거부 재시도 1회마다 입력 프롬프트(tokens_in)가 다시 전송·처리되어 입력 토큰 비용이 retry_waste 배 만큼 낭비된다고 가정합니다. 제공자에 따라 429 응답은 과금되지 않을 수 있으며, 그 경우 retry-waste=0 으로 두면 낭비 크레딧은 0 으로 계산됩니다. 모델과 입출력 토큰이 같으면 결과물당 '유효' 크레딧은 두 방식 모두 동일합니다.
```

---

## 🔬 `cost-compare` 는 어떻게 계산하나요?

**공통(두 방식 동일)**

- 결과물 1건의 유효 크레딧 = `(tokens_in × 입력단가 + tokens_out × 출력단가) / credit_usd`
- 모델과 입출력 토큰이 바뀌지 않으므로 **두 방식의 "결과물당 유효 크레딧"은 정의상 같습니다.** 프로그램은 이를 계산해 같음을 확인(`same_useful_credits_per_deliverable: true`)하고, 순차 조절 쪽 실제 기록 크레딧 합이 `jobs × 유효 크레딧` 과 같은지도 검증(`sequential_credit_identity_verified`)합니다.

**병렬 폭식 시뮬레이션 (`simulate_parallel_burst`)**

- 워커 `--parallel`(기본 10)개가 한도 조절 없이 동시에 요청합니다.
- 제공자 하드 한도(100%)를 넘는 요청은 `429` 로 거부됩니다.
- 429 를 맞은 워커는 같은 작업을 지수 백오프(`--backoff` × 2^(k−1), 최대 `--backoff-max`)로 재시도합니다.
- **낭비 크레딧** = `429 횟수 × tokens_in × retry_waste × 입력단가 / credit_usd` — 거부된 재시도도 프롬프트 입력 토큰을 다시 전송·처리한다는 가정입니다.

**순차 조절 시뮬레이션 (`_sequential_elapsed`)**

- 실제 스케줄러와 같은 엔진(동시성 1 + 토큰 버킷 + 롤링 윈도 + 자동 일시정지)으로 `--jobs` 건을 가상 시계에서 처리합니다.
- 429 재시도는 **0회**, 낭비 크레딧은 **0** 입니다.

**반드시 알아 둘 가정과 한계**

1. **429 과금은 제공자 정책에 따라 다릅니다.** 많은 제공자가 429 거부 응답 자체는 과금하지 않습니다. 그 경우 `--retry-waste 0` 을 주면 낭비 크레딧은 0으로 계산되며, 순차 조절의 이점은 "크레딧 절약"이 아니라 **재시도 대기·타임아웃 위험 감소와 안정적인 완료 시간 예측**입니다. 기본값 `--retry-waste 1.0` 은 "거부된 재시도도 입력 프롬프트를 다시 처리·과금한다"는 보수적 가정입니다.
2. **순차 조절은 일부러 느립니다.** 완료 시간이 더 길어지는 것이 정상이며(속도를 낮춘 대가), 결과물당 유효 크레딧은 그대로입니다. `cost-compare` 는 이 시간 차이를 숨기지 않고 함께 출력합니다.
3. **시뮬레이션 모델입니다.** 실제 네트워크 지연 분포, 제공자별 429 정책(헤더 기반 재시도 지시 등), 토큰 계산 방식(토크나이저)은 단순화되어 있습니다. 숫자는 "같은 조건에서 무엇이 달라지는가"를 보여 주는 비교용입니다.
4. **`latency_seconds` 는 예시 값**입니다. `providers.json` 에서 본인 환경에 맞게 바꾸세요.

---

## ⚙️ `providers.json` 설정

첫 실행 시 상태 파일 옆에 `providers.json` 이 생성됩니다(예시는 저장소의 [`providers.example.json`](providers.example.json) 과 동일).

> ⚠️ **아래 한도·단가는 공식 최신 수치가 아니라 "예시 기본값"입니다.** 플랜·모델·시점마다 달라지므로, 반드시 본인 계정의 실제 한도와 단가로 수정해서 쓰세요. `0` 또는 `null` 은 "해당 한도 없음(무제한)"을 뜻합니다.

| provider(예시) | requests 분/시/일 | tokens 분/시/일 | 입력/출력 단가(USD/1M, 예시) | latency(예시) |
|---|---|---|---|---|
| `openai` | 30 / 600 / 3,000 | 60,000 / 1,000,000 / 10,000,000 | 0.15 / 0.60 | 6.0s |
| `anthropic` | 20 / 400 / 2,000 | 80,000 / 1,200,000 / 12,000,000 | 0.80 / 4.00 | 8.0s |
| `google` | 15 / 300 / 1,000 | 60,000 / 600,000 / 3,000,000 | 0.10 / 0.40 | 2.0s |
| `ollama` | 60 / 3,600 / 100,000 | 1,000,000 / 60,000,000 / 1,000,000,000 | 0 / 0 | 10.0s |

```json
{
  "version": 1,
  "providers": {
    "my-provider": {
      "label": "내 플랜",
      "default_model": "my-model",
      "limits": {
        "requests": { "minute": 15, "hour": 300, "day": 1000 },
        "tokens":   { "minute": 60000, "hour": 600000, "day": 3000000 }
      },
      "pause_threshold": 0.85,
      "pricing_usd_per_mtok": { "input": 0.10, "output": 0.40 },
      "credit_usd": 0.001,
      "latency_seconds": 2.0
    }
  }
}
```

- `pause_threshold` (0~1): 한도의 이 비율에 닿기 전에 자동 일시정지합니다. 1.0 이면 하드 한도까지 허용합니다.
- `credit_usd`: 1 credit 이 몇 USD 인지. 화면의 `credits` 표시가 이 값으로 환산됩니다.
- `latency_seconds`: 작업 1건의 예상 소요 시간(동시성 1에서 다음 작업 시작 간격에 반영).
- `providers.json` 에 새 제공자를 추가하면 `enqueue --provider <이름>` 과 `cost-compare --provider <이름>` 에서 바로 쓸 수 있습니다.

---

## 📁 파일 구조

```text
ai-quota-queue/
├── ai_quota_queue.py        # 단일 파일 CLI + 스케줄러 + 시뮬레이터 (표준 라이브러리만)
├── providers.example.json   # 제공자 한도·단가 설정 예시 (예시 기본값)
├── tests/
│   ├── __init__.py
│   └── test_queue.py        # unittest 자동 테스트 (75개)
├── README.md                # 한국어 + English
├── LICENSE                  # MIT
└── .gitignore
```

런타임 데이터(저장소에 커밋되지 않음, `.gitignore` 처리):

```text
~/.ai-quota-queue/
├── state.json       # 작업 큐 · 사용량 이벤트 · 토큰 버킷 · 카운터 (권한 0600)
└── providers.json   # 제공자 한도·단가 설정
```

---

## 🧪 테스트

```bash
# 저장소 루트에서
python3 -m unittest discover -s tests -v
# 또는
python3 -m unittest -v
```

테스트 범위(총 **75개**, 전부 통과):

- 토큰 버킷 충전·대기 시간·소비·직렬화
- 제공자 설정 로더·검증(잘못된 JSON/한도/임계치/단가 등)
- 큐 기본 기능(enqueue 검증, 영속성, 우선순위 정렬, pause/resume/reset)
- 쿼터 검사(토큰 버킷, 분/일 롤링 윈도, 토큰 분당 한도, 한도 초과 단일 작업(oversized task) 거부 — 빈 윈도 포함)
- 순차 스케줄링(동시성 1 비겹침, 자동 일시정지, Dry-run 상태 불변, 수동 일시정지, `--limit`, `--max-wait`, 가상 시계 실제 실행, 실패 처리)
- `cost-compare`(유효 크레딧 동일성 불변식, 429 낭비 계산, `--retry-waste 0`, 무제한·무료 제공자, 입력 검증)
- CLI 통합 테스트(subprocess: 전체 수명주기, JSON 출력, 전역 옵션 위치, 오류 종료 코드)
- 저장소 위생(필수 파일, MIT 라이선스, .gitignore, README 명령어/English 포함, 전화번호·이메일 패턴 미포함)

### 🔧 기술 스택

- Python 3.9+ 표준 라이브러리만 사용 (`argparse`, `json`, `dataclasses`, `heapq`, `pathlib`, `tempfile`, `unittest` …)
- 외부 패키지 0개 · 설치 0단계 · 네트워크 호출 0회

---

## ⚠️ 주의사항 · 한계

- **실제 AI API를 호출하지 않습니다.** 이 도구는 큐·한도 계산·사용량 원장을 담당합니다. 실제 호출 스크립트와 연결할 때는 이 도구가 계산한 순서·대기 시간을 따르세요.
- **`state.json` 에는 작업 제목과 사용량이 들어갑니다.** 개인 프롬프트 제목을 쓰는 경우 저장소에 커밋하지 마세요(기본 상태 경로는 저장소 밖이며 `.gitignore` 로도 막혀 있습니다). 상태 파일은 `0600` 권한으로 생성됩니다.
- **API 키를 저장하지 않습니다.** 키가 필요한 호출은 여러분의 실행 스크립트 쪽에서 관리하세요.
- **한도 수치는 예시입니다.** 제공자 약관·한도는 바뀔 수 있으니 직접 확인해 `providers.json` 을 갱신하세요.
- **동시성은 항상 1입니다.** 여러 워커가 필요하면 여러 상태 파일(또는 향후 로드맵의 멀티 워커)을 사용해야 합니다.
- **단일 작업이 하드 한도보다 크면 실행할 수 없습니다.** 이 도구는 그런 작업(oversized task)을 대기시키지 않고 `failed`(실행 거부)로 처리하며, 한도를 몰래 넘겨 실행하지 않습니다. 작업을 나누거나 `providers.json` 한도를 조정하세요.
- **시계 변경**: 시스템 시계가 뒤로 가면 토큰 버킷은 리필을 건너뛰고, 롤링 윈도는 이벤트 타임스탬프 기준으로 계산됩니다.

---

## 🗺️ 로드맵

- [ ] 실제 호출 커맨드 훅(`--exec-cmd`)으로 작업별 실행 결과·실측 토큰 기록
- [ ] `providers.json` 편집 없이 `config set` 으로 한도 변경
- [ ] 제공자별 429 헤더(`Retry-After`) 기반 백오프 모델
- [ ] 멀티 워커(제공자별 동시성) 옵션

---

## 📄 라이선스

[MIT](LICENSE) © 2026 ai-quota-queue contributors

---

## English

**ai-quota-queue** is a zero-dependency, single-file **Python 3 CLI queue scheduler** that stops parallel AI calls from burning through your quotas. You register jobs with a priority (`high` / `normal` / `low`) and estimated input/output tokens plus request count. The scheduler runs them **sequentially (concurrency = 1)** and **auto-pauses** whenever a provider's rolling **per-minute / per-hour / per-day** request or token usage would hit `limit × pause_threshold` (default 85%). A per-provider **token bucket** smooths per-minute pacing, while sliding windows enforce the hard rolling limits.

**Oversized jobs are rejected, never waved through**: if a single job's requests or tokens exceed any hard window limit (`task cost > limit`), it could never fit even in an empty window — so `check_quota` returns `allowed=False, oversized=True`, the job is marked `failed` with an `oversized task` reason (`error`, and `rejected`/`jobs_rejected` in the run report), and the queue moves on without waiting. Split the job or raise the limit in `providers.json`.

**The invariant**: model and input/output tokens stay the same, so the **useful credits per deliverable are unchanged** — what sequential throttling eliminates is **wasted 429-retry credits** and their backoff delays.

### Quick start

```bash
git clone https://github.com/lasesed-hub/ai-quota-queue.git
cd ai-quota-queue

python3 ai_quota_queue.py enqueue "Draft weekly report" --provider openai --priority high --tokens-in 1500 --tokens-out 600
python3 ai_quota_queue.py enqueue "Summarize long contract" --provider openai --priority high --tokens-in 30000 --tokens-out 4000
python3 ai_quota_queue.py status
python3 ai_quota_queue.py run --dry-run
python3 ai_quota_queue.py run
python3 ai_quota_queue.py cost-compare --provider google --jobs 30 --parallel 10
```

Default state: `~/.ai-quota-queue/state.json` and `~/.ai-quota-queue/providers.json` (created automatically; override with `--state PATH --providers PATH`, or env vars `AI_QUOTA_QUEUE_STATE` / `AI_QUOTA_QUEUE_PROVIDERS`).

### Commands

| Command | Purpose |
|---|---|
| `enqueue <title...>` | Add a job (`--provider`, `--model`, `--priority`, `--tokens-in`, `--tokens-out`, `--requests`) |
| `status` | Show queue state, jobs, and per-provider rolling usage vs limits |
| `run` | Execute sequentially with auto-pause / wait / resume (`--limit N`, `--max-wait SECONDS`) |
| `run --dry-run` | Simulate on a virtual clock; **does not modify the state file** |
| `pause [reason...]` | Manual pause (blocks `run`) |
| `resume` | Clear manual/auto pause |
| `cost-compare` | Compare parallel burst (with 429 retries) vs sequential throttling |
| `reset` | Clear jobs, usage, buckets, counters (keeps `providers.json`) |

Every command supports `--json`.

### `cost-compare` explained

- Per-deliverable useful credits = `(tokens_in × input_price + tokens_out × output_price) / credit_usd` — **identical in both modes**, and the tool verifies it.
- **Parallel burst**: `--parallel` workers ignore limits; requests beyond the provider's hard rolling limits get `429` and are retried with exponential backoff (`--backoff`, capped by `--backoff-max`). Wasted credits = `429_count × tokens_in × retry_waste × input_price / credit_usd`.
- **Sequential throttling**: same scheduler engine (concurrency 1 + token bucket + sliding windows + auto-pause), **0 retries, 0 wasted credits**.
- **Honest caveats**: many providers do **not** bill 429 responses — pass `--retry-waste 0` to model that (wasted credits become 0, and the benefit is retry/time stability rather than credit savings). Sequential mode is intentionally **slower**; the comparison prints both elapsed times. All provider limits/prices in `providers.example.json` are **illustrative defaults**, not official or current figures — edit `providers.json` for your plan.

### Tests

```bash
python3 -m unittest discover -s tests -v   # 75 tests, stdlib only
```

### Notes

- This tool does **not** call AI APIs. It is a scheduler and usage ledger; wire your own invocation script to it.
- No API keys, no network calls, no telemetry. State is local JSON (`0600`), ignored by `.gitignore` via `.ai-quota-queue/`.
- License: [MIT](LICENSE).


---

## 🧰 More tools from @lasesed-hub

무의존성(MIT) AI 생산성 툴 시리즈입니다. 하나가 도움이 됐다면 다른 툴도 둘러보고 ⭐를 눌러 주세요 — 해외 사용자를 위해 모든 README는 영문 + 한국어입니다.

| Repo | What it does |
|---|---|
| [benefit-radar-kr](https://github.com/lasesed-hub/benefit-radar-kr) | Korean birthday perks, welfare programs & free contest deadlines in one PWA — [live demo](https://lasesed-hub.github.io/benefit-radar-kr/) |
| [multi-ai-hub](https://github.com/lasesed-hub/multi-ai-hub) | Quota, task log & prompt handoff hub for ChatGPT / Claude / Gemini / Ollama (CLI + local dashboard) |
| [handoff-at-14](https://github.com/lasesed-hub/handoff-at-14) | Writes a ready-to-paste `HANDOFF.md` when your AI budget hits 14% (Claude Code skill + CLI) |
| [ai-quota-queue](https://github.com/lasesed-hub/ai-quota-queue) **(this repo)** | Auto-pause → sequential queue scheduler that stops parallel AI calls from burning quota |
| [thermal-governor-ai](https://github.com/lasesed-hub/thermal-governor-ai) | CPU/GPU thermal guardian: warn → throttle → pause → auto-resume (dry-run by default) |
| [ps-agent-runner](https://github.com/lasesed-hub/ps-agent-runner) | Guarded PowerShell batch runner for isolated environments (dry-run by default) |
| [human-ai-desk](https://github.com/lasesed-hub/human-ai-desk) | Emergency input-lock killswitch + human desk ↔ AI workspace separation launcher & HUD |
| [hallu-guard-testbed](https://github.com/lasesed-hub/hallu-guard-testbed) | Hallucination taxonomy, zero-trust claim verifier, replay detection, rollback & freeze |
| [path-anchor-a](https://github.com/lasesed-hub/path-anchor-a) | Freezes project paths into `WORKSPACE_MAP.md` once so AI sessions stop hunting folders |

If one of these saves you time, a ⭐ on the repo helps others find it.

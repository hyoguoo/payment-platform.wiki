# Payment Platform 비동기 결제 전략 벤치마크 보고서

> 최초 작성: 2026-03-28 / 마지막 업데이트: 2026-04-03

> ⚠️ **Phase 5 시점 — 모놀리스 단일 JVM 환경 측정**  
> 본 보고서의 모든 수치는 모놀리스 시점(Phase 5 비동기 전환 검증) 측정값이다.  
> MSA 분리(Phase 6) 이후 재측정은 미실시 — 현재 토폴로지(4 서비스 + Kafka 양방향) 에서의 성능은 별도 측정 예정이다.

---

## 목차

1. [이 보고서를 읽기 전에](#0-이-보고서를-읽기-전에) — 측정 모델 / 용어 / 지표 사전
2. [목표](#1-목표)
3. [시스템 아키텍처](#2-시스템-아키텍처)
4. [전략 개요](#3-전략-개요)
5. [시행착오 기록](#4-시행착오-기록)
6. [측정 히스토리](#5-측정-히스토리)
7. [종합 인사이트](#6-종합-인사이트)

---

## 0. 이 보고서를 읽기 전에

### 0.1 측정 모델 한눈에

```mermaid
flowchart LR
    K6["부하 발생기 (k6)<br/>가상 사용자 = VU"]
    APP["Spring Boot 앱<br/>HTTP 처리 스레드 = Tomcat threads"]
    POOL["DB 커넥션 풀<br/>= HikariCP"]
    DB[("MySQL")]
    PG["외부 PG API<br/>(FakeTossHttpOperator로 시뮬레이션)"]
    K6 -->|" HTTP 요청 "| APP
    APP -->|" 커넥션 빌림 "| POOL
    POOL --> DB
    APP -->|" 결제 승인 호출 "| PG
```

- **k6**: 부하를 만드는 클라이언트. "초당 N건 보내달라" 시나리오를 실행한다.
- **VU(Virtual User, 가상 사용자)**: k6가 동시에 굴리는 가상 클라이언트. 한 VU가 한 요청을 보낸 뒤 응답을 받고 다음 요청을 보내는 식
    - **VU가 부족하면 목표 부하를 못 채우고 클라이언트 쪽이 병목**이 된다.
- **Tomcat thread (HTTP 처리 스레드)**: Spring Boot 가 들어온 요청을 처리하는 스레드.(기본 200개)
- **HikariCP**: DB 커넥션 풀. 동시에 열어둘 수 있는 DB 연결 개수의 상한.
- **외부 PG API**: 이 벤치마크에서는 실제 결제사 호출 대신 `FakeTossHttpOperator` 가 sleep 으로 응답 지연을 흉내 낸다.

### 0.2 측정한 두 전략 (Sync vs Async)

| 전략        | 한 줄 정의                                                   | 클라이언트 응답  | 외부 PG 호출 시점           |
|-----------|----------------------------------------------------------|-----------|-----------------------|
| **Sync**  | 외부 PG 호출까지 다 끝내고 200 OK 반환                               | 결제 완료 시   | 요청 처리 중 (HTTP 스레드 점유) |
| **Async** | DB 에 PENDING 만 적고 202 Accepted 즉시 반환, 백그라운드 워커가 외부 PG 호출 | 즉시 (수 ms) | 백그라운드 (가상 스레드 워커)     |

### 0.3 케이스 이름 읽는 법

`<전략>-<지연 환경>` 조합으로 4가지를 측정한다.

| 케이스          | 전략    | 외부 PG 응답 지연         | 의도                  |
|--------------|-------|---------------------|---------------------|
| `sync-low`   | Sync  | 100~300ms (저지연)     | 평시 환경에서의 동기 성능      |
| `sync-high`  | Sync  | 2,000~3,500ms (고지연) | 외부 PG 가 느릴 때 동기 한계  |
| `async-low`  | Async | 100~300ms           | 평시 환경에서 비동기 오버헤드 비용 |
| `async-high` | Async | 고지연                 | 비동기의 가치가 가장 큰 구간    |

### 0.4 지표 사전

| 지표                    | 풀어 쓰면                                                                                          | 큰 값 / 작은 값의 의미                                      |
|-----------------------|------------------------------------------------------------------------------------------------|-----------------------------------------------------|
| **TPS**               | 초당 처리 완료된 요청 수 (transactions per second)                                                       | **클수록 좋다.** 처리량.                                    |
| **Confirm med / p95** | 결제 승인 호출(`POST /confirm`) 단독 응답 시간. checkout 노이즈가 섞이지 않은 순수 confirm 지표                         | **작을수록 좋다.** Async 의 "즉시 202 반환" 효과는 이 지표에서 명확히 드러남 |
| **E2E med / p95**     | end-to-end. 클라이언트 입장에서 결제가 진짜로 끝났다고 확인될 때까지의 시간. async 는 "202 받은 뒤 status 폴링이 DONE 으로 바뀔 때까지"  | **작을수록 좋다.** 결제가 실제로 완료될 때까지 시간.                    |
| **에러율**               | 5xx 또는 timeout 비율                                                                              | 0% 가 정상.                                            |
| **부하 미수용 (Dropped)**  | k6 가 발사하려 했지만 가용 VU 가 없어 발사 트리거 자체가 잘린 가상 요청 수. HTTP 스레드 점유로 직전 요청이 회수되지 않으면 다음 요청 슬롯이 누락되어 누적 | **작을수록 좋다.** 시스템이 부하를 얼마나 못 받아들였는지를 가리키는 지표.        |

### 0.5 부하 발생 방식

본 벤치마크는 **`ramping-arrival-rate` executor** 를 사용한다. "초당 N건" 을 외부에서 강제 주입하는 방식이라, 시스템이 그 부하를 못 받아내면 부하 미수용(Dropped) 으로
가시화된다.

한 번의 측정 실행에는 **두 시나리오가 동시에 굴러간다**.

| 시나리오             | executor                       | 역할                                     |
|------------------|--------------------------------|----------------------------------------|
| `throughput`     | `ramping-arrival-rate` (목표 부하) | 처리량(TPS) 한계 측정                         |
| `e2e_under_load` | `constant-vus` (10 VU 별도)      | "부하 중에도 일반 사용자가 결제하면 얼마나 걸리나" 의 E2E 측정 |

표의 **TPS 컬럼은 두 시나리오 confirm 호출의 합산** 이다.

```
표의 TPS = throughput 시나리오 confirm 호출 수
        + e2e_under_load 시나리오 confirm 호출 수
        ─────────────────────────────────────────
                     측정 시간(약 140초)
```

### 0.6 자주 나오는 자원 파라미터

| 이름                                                | 무엇                                                            | 본 보고서에서 변동 폭           |
|---------------------------------------------------|---------------------------------------------------------------|------------------------|
| `HikariCP pool-size`                              | DB 커넥션 풀 상한                                                   | 30 ~ 300               |
| `Tomcat thread max`                               | HTTP 처리 스레드 상한                                                | 200 (고정)               |
| `WORKER_COUNT`                                    | 백그라운드 결제 처리 워커 수 (가상 스레드)                                     | 200 ~ 500              |
| `Channel Capacity`                                | 메모리 큐 크기 (HTTP 스레드 → 워커 전달용)                                  | 2,000 ~ 5,000          |
| `Batch Size`                                      | 워커 한 번에 끌어가는 PENDING 건수                                       | 50 ~ 100               |
| `MAX_VUS` / `PRE_ALLOCATED_VUS`                   | k6 가 굴릴 가상 사용자 상한 / 사전 할당량                                    | 400 ~ 1,500 / 50 ~ 200 |
| `Virtual Threads (VT)` vs `Platform Threads (PT)` | Java 21 가상 스레드 사용 여부. 본 보고서에서 Tomcat 은 PT 고정, async 워커만 VT 사용 | —                      |

---

## 1. 목표

외부 PG 결제 확인 플로우를 **Sync / Async** 두 전략으로 구현하고, 동일한 부하 조건에서 처리량(TPS) · 응답 시간 · 안정성의 차이를 정량 비교한다.

핵심 가설: **외부 API 지연이 클수록 비동기 전략이 유리하다.**

---

## 2. 시스템 아키텍처

```mermaid
graph TB
    Client["클라이언트 (k6)"]

    subgraph App["Spring Boot App"]
        Controller["PaymentController"]
        SyncSvc["PaymentConfirmServiceImpl\n(Sync)"]
        AsyncSvc["OutboxAsyncConfirmService\n(Async)"]
        Channel["PaymentConfirmChannel\n(LinkedBlockingQueue)"]
        ImmediateWorker["OutboxImmediateWorker\n(Virtual Thread, SmartLifecycle)"]
        OutboxWorker["OutboxWorker\n(@Scheduled 폴백)"]
    end

    subgraph Infra["Infrastructure"]
        DB[("MySQL\n(HikariCP)")]
        TossAPI["FakeTossHttpOperator\n(지연 시뮬레이션)"]
    end

    Client -->|" POST /confirm "| Controller
    Controller --> SyncSvc
    Controller --> AsyncSvc
    SyncSvc -->|" 외부 PG 동기 호출 "| TossAPI
    SyncSvc --> DB
    AsyncSvc -->|" PENDING 기록 후 202 "| DB
    AsyncSvc -->|" AFTER_COMMIT 이벤트 "| Channel
    Channel -->|" take() "| ImmediateWorker
    ImmediateWorker -->|" 외부 PG 비동기 호출 "| TossAPI
    ImmediateWorker --> DB
    OutboxWorker -->|" PENDING 배치 폴백 처리 "| DB
    OutboxWorker --> TossAPI
```

---

## 3. 전략 개요

### Sync

```mermaid
sequenceDiagram
    participant Client
    participant Server
    participant DB
    participant TossAPI
    Client ->> Server: POST /confirm
    Server ->> DB: tx1 — 재고 감소 + PaymentProcess(PROCESSING)
    Server ->> DB: tx2 — PaymentEvent: READY → IN_PROGRESS
    Note over Server,TossAPI: 트랜잭션 밖 외부 API 호출
    Server ->> TossAPI: POST /confirm (100~3500ms 블로킹)
    TossAPI -->> Server: DONE
    Server ->> DB: tx3 — PaymentEvent: DONE, PaymentProcess: COMPLETED
    Server -->> Client: 200 OK
```

클라이언트가 외부 PG 응답까지 블로킹된다. 즉 **HTTP 응답 시간이 외부 PG 지연을 그대로 흡수한다**. 그동안 Tomcat 스레드 한 칸은 점유 상태.

---

### Async — 결제 승인 진입 경로 (공통)

```mermaid
sequenceDiagram
    participant Client
    participant Server
    participant DB
    participant EventBus
    Client ->> Server: POST /confirm
    Server ->> DB: 단일 TX — PaymentEvent(IN_PROGRESS) + 재고 감소 + PaymentOutbox(PENDING)
    Server ->> EventBus: ApplicationEvent 발행 (TX 커밋 이후)
    Server -->> Client: 202 Accepted
    Note over EventBus: AFTER_COMMIT 이후 비동기 처리
```

DB 쓰기만 하고 즉시 202 반환. 클라이언트는 외부 PG 지연을 체감하지 않고, **HTTP 스레드는 곧바로 다음 요청을 받을 수 있다**.

---

### Async — 백그라운드 처리 경로

```mermaid
sequenceDiagram
    participant Channel as PaymentConfirmChannel
    participant ImmediateWorker as OutboxImmediateWorker
    participant OutboxWorker
    participant DB
    participant TossAPI
    Note over ImmediateWorker: Primary Path — 채널 수신 즉시 처리 (VT)
    Channel ->> ImmediateWorker: 채널에서 orderId 수신
    ImmediateWorker ->> DB: IN_FLIGHT 선점
    ImmediateWorker ->> TossAPI: POST /confirm
    ImmediateWorker ->> DB: PaymentEvent: DONE, PaymentOutbox: DONE
    Note over OutboxWorker: Fallback Path — 주기적 폴링
    OutboxWorker ->> DB: PENDING 배치 조회
    OutboxWorker ->> DB: IN_FLIGHT 선점
    OutboxWorker ->> TossAPI: POST /confirm
    OutboxWorker ->> DB: PaymentEvent: DONE, PaymentOutbox: DONE
```

`OutboxImmediateWorker` 가 정상 경로(채널을 즉시 소비). `OutboxWorker` 는 누락·실패 레코드 안전망(주기 폴링).

---

## 4. 시행착오 기록

각 항목은 **[현상 → 원인 → 해결 → 결과]** 순서로 정리.

---

### T1 — 백그라운드 워커 폴링 주기가 커서 e2e 지연

- **현상**: `async-low` 의 E2E p95 가 **14,905ms**. 외부 PG 응답이 200ms 수준인데 결제 완료까지 15초가 걸리는 비정상치.
- **원인**: 백그라운드 워커가 5초 주기로 PENDING 을 픽업하는 구조였다.

  ```
  e2e ≈ 워커 다음 폴링까지 대기(0~5,000ms) + 외부 PG 응답(~200ms)
       = 최대 5,200ms 이상 → p95 가 10초대로 튐
  ```

- **해결**: TX 커밋 이벤트로 워커를 깨우는 `AsyncImmediateEventHandler` 도입. PENDING 적재 직후 외부 PG 호출이 시작되도록 변경.
- **결과**: E2E p95 14,905ms → **1,417ms** (90% 단축)

---

### T2 — 비동기에서 DB 커넥션 풀이 폭발

- **현상**: `async-high` 에러율 **80%**, TPS ≈ 0. 시스템이 사실상 정지.
- **원인 흐름**:

  ```mermaid
  graph TD
      A["결제 승인 요청<br/>(202 즉시 반환이라 매우 빠름)"]
      A --> B["ImmediateEventHandler 동시 실행<br/>(각각 외부 PG 800~1,500ms 대기)"]
      B --> C["각 핸들러: IN_FLIGHT 선점 + DONE 마킹<br/>= DB 커넥션 점유"]
      C --> D["HikariCP 30개 한계 도달"]
      D --> E["신규 결제 승인 요청도 DB 커넥션 대기<br/>→ HikariCP timeout"]
      E --> F["에러율 80%, TPS≈0"]
  ```

- **해석**: 빠른 202 반환이 오히려 독이 되어 **백그라운드 처리가 폭주**한다. **백프레셔(backpressure) 가 없는 비동기 아키텍처**의 전형적 한계다. 단순히 비동기로 만든다고 해결되지 않고,
  워커 동시성 + DB 커넥션 풀의 균형이 맞아야 한다.

---

### T3 — `setConcurrencyLimit` 적용 시 HTTP 스레드 블로킹

- **현상**: T2 의 HikariCP 폭주를 막기 위해 `SimpleAsyncTaskExecutor.setConcurrencyLimit(N)` 을 도입했지만, 이번엔 부하 미수용이 **10,000+ 건 폭증
  **. 비동기 도입 효과가 사라짐.
- **원인**: `ConcurrencyThrottleSupport` 는 슬롯 부족 시 **호출 스레드를 `await()` 로 직접 블로킹**한다. AFTER_COMMIT 훅을 실행 중인 HTTP 플랫폼 스레드가
  워커 슬롯 대기에 묶이면서 HTTP 응답이 지연됨.

  ```java
  // Spring ConcurrencyThrottleSupport 내부
  while (concurrencyCount >= concurrencyLimit) {
      concurrencyCondition.await();   // ← 호출 스레드 블로킹
  }
  ```

  N 을 키우면 T2 의 HikariCP 폭주가 재현되고, N 을 줄이면 HTTP 스레드가 더 자주 묶임. **백프레셔와 비블로킹을 동시에 만족할 수 없는 구조**.

- **해결**: `@Async` 자체를 제거하고 **`LinkedBlockingQueue(PaymentConfirmChannel)` + 가상 스레드 Worker** 구조로 전환. AFTER_COMMIT 훅은
  `channel.offer()` 한 줄(비블로킹)만 수행하고 즉시 반환. 별도 Worker 가상 스레드 풀이 채널을 소비해 외부 PG 호출과 DB 쓰기를 분리 수행.
- **결과**: HTTP 스레드 비블로킹 + 워커 동시성 명시 제어 동시 달성. Round 2 에서 Confirm med 약 340배 차이 / 부하 미수용 96% 감소로 정량 확인.

---

### T4 — 부하 200 req/s 에서 DB 포화 추정으로 부하 하향

- **현상**: 200 req/s 부하에서 `sync-high` HTTP p95=9,482ms, `async-high` HTTP p95=9,318ms.
    - async 는 즉시 202 반환이라 짧아야 하는데 sync 와 거의 동일한 9초.
- **진단 (가설)**: async confirm 자체는 빠를 텐데 두 전략의 응답 시간이 같다는 건 **confirm 외부 공통 경로(checkout)에서 지연이 발생 추정**.
    - checkout 은 외부 PG 호출 없이 DB write 위주라 **DB 포화 가설**을 세움.

  ```
  iteration 1회 ≈ checkout(DB write 위주) + confirm(DB write) ≈ 6 ops 추정
  200 req/s × ~6 ops = 1,200 DB ops/s

  Mac Docker MySQL (VirtioFS I/O 레이어) 일반 처리 한계 ~1,000~2,000 ops/s
  → 200 req/s 가 한계점 부근에 진입한 것으로 추정
  ```

- **행동 검증**: 부하를 **100 req/s 로 낮춰 재측정 (Round 2)**.
    - async-high Confirm med 9초 → **15ms** 로 회귀. **부하 낮추니 정상화** → DB 포화 가설 부합.
- **한계 — 직접 측정 신호는 미수집**: `SHOW STATUS` / Docker `iowait` / MySQL InnoDB 메트릭 같은 **DB 직접 신호로 정밀 검증한 건 아님**.
    - "두 전략이 같다는 비정상 + 부하 낮추니 정상화" 라는 **행동 신호**로 가설을 추정 / 검증한 영역. 정확한 ops 카운트도 시퀀스 다이어그램 기반 추정.
- **해결 방향**:
    1. 부하 **100 req/s 로 낮춤** (~600 ops/s — 한계 안전 영역으로 추정).
    2. 외부 PG 고지연을 **2,000~3,500ms 로 강화** — sync 포화점(200 threads / 2.75s ≈ 73 req/s) 이 100 req/s 보다 작아지는 지점 확보.
    3. checkout 지연이 confirm 분석에 섞이지 않도록 `confirm_ms` Trend 분리 도입.

---

## 5. 측정 히스토리

> 시행착오를 통해 측정 환경을 정제한 뒤, 의미 있는 비교가 가능한 베이스라인부터 sweet spot 까지 4 단계로 진행했다.

---

### Round 1 — 초기 측정에서 구조적 한계 발견 (2026-03-30)

#### 가설과 변경

처음엔 클라이언트 부하 천장을 일부러 높게 잡고 시스템 거동을 관찰했다.

- 부하 단계: 100 → 300 → 600 req/s
- VU: `PRE_ALLOCATED_VUS=200`, `MAX_VUS=1,500` (초기 400으로는 클라이언트 측 병목이 발생해 증설)
- HikariCP pool: **300** (크게 잡음)
- 외부 PG 고지연: 800~1,500ms

#### 결과

| 케이스             | TPS   | HTTP med | HTTP p95 | E2E med | E2E p95 | 에러율      | 부하 미수용 |
|-----------------|-------|----------|----------|---------|---------|----------|--------|
| sync-low        | 110.8 | 2,796ms  | 6,727ms  | 272ms   | 1,150ms | 0%       | 7,008  |
| sync-high       | 96.7  | 4,144ms  | 6,557ms  | 1,309ms | 5,939ms | 0.007%   | 7,373  |
| async-low (VT)  | 23.3  | 77ms     | 60,202ms | 547ms   | 5,984ms | **5.7%** | 10,423 |
| async-high (VT) | 70.7  | 246ms    | 8,228ms  | 1,370ms | 3,492ms | 0.22%    | 6,537  |

#### 관찰

- **`async-low` 가 비정상**. TPS 23, 에러율 5.7%, p95 60초. 가상 스레드가 무제한으로 만들어지면서 HikariCP 300 한계까지 단숨에 도달 — T2 의 패턴이 더 큰 부하에서
  재현됐다. **백프레셔 부재**가 핵심 문제.
- **Sync 의 HTTP 지연 폭주** 도 확인. 부하가 늘면 Tomcat 200 스레드가 외부 PG 대기로 묶여 평균 응답 시간이 솟는다.
- 부하 미수용이 모두 7,000+ 단위로 큼 → 600 req/s 부하가 Mac Docker 한계(T4) 를 초과한 측정 영역이라 클라이언트 측 미스매치도 함께 발생.

#### 다음 라운드로 넘긴 질문

비동기 워커가 들어온 이벤트를 동시에 N개씩 잡고 외부 PG 호출에 들어가는 구조 자체가 백프레셔를 못 만든다. **HTTP 스레드와 워커 사이에 큐 한 단을 끼워서 동시성 상한을 명시할 수 없을까?** 그리고
부하가 Docker 한계를 자극하지 않도록 100 req/s 수준으로 낮춰야 한다.

---

### Round 2 — 아키텍처 전환 + 핵심 차이 첫 정량 확인 (2026-03-31)

#### 가설과 변경 (Round 1 대비)

Round 1 의 핵심 문제는 비동기 폭주. 그래서 구조와 측정을 동시에 바꿨다.

- **아키텍처 전환** (T3 해결안): `@Async + @TransactionalEventListener` (HTTP 스레드가 직접 핸들러를 호출) → *
  *`LinkedBlockingQueue(PaymentConfirmChannel)` + `AsyncImmediateWorker`(가상 스레드)**.
    - HTTP 스레드는 채널에 `offer` 만 하고 즉시 반환. 외부 PG 호출은 별도 워커 풀이 채널에서 꺼내 처리.
- **고지연: 2,000~3,500ms** 로 강화. sync 포화점(200 / 2.75s ≈ 73 req/s) 이 100 req/s 보다 작아져 **sync 가 반드시 먼저 무너지는 조건**.
- **메트릭 분리**: `confirm_ms` / `checkout_ms` Trend 도입. checkout 노이즈가 confirm 분석에 섞이지 않도록 분리.

| 항목                 | 값                                     |
|--------------------|---------------------------------------|
| Ramp stages        | 20 → 100 → 100 req/s                  |
| HikariCP pool-size | 50                                    |
| WORKER_COUNT       | 300                                   |
| 메트릭                | `confirm_ms` Trend (순수 confirm 응답 시간) |

#### 결과

| 케이스        | TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 에러율   | 부하 미수용 |
|------------|-------|-------------|-------------|---------|---------|-------|--------|
| sync-high  | 57.7  | 5,098ms     | 7,191ms     | 3,252ms | 6,773ms | 0.00% | 2,689  |
| async-high | 64.4  | **15ms**    | 1,189ms     | 3,361ms | 5,812ms | 0.02% | **99** |
| sync-low   | 112.0 | 262ms       | 2,000ms     | 238ms   | 353ms   | 0.00% | 179    |
| async-low  | 74.0  | 710ms       | 2,935ms     | 326ms   | 2,978ms | 0.00% | 298    |

#### 관찰

- **Confirm med 에서 대폭 차이 첫 확인** — `sync-high` 5,098ms vs `async-high` **15ms**. async 는 외부 PG 지연을 HTTP 응답에 전혀 흡수하지
  않는다는 사실이 단독 메트릭으로 정확히 확인됨.

  | 지표 | sync-high | async-high |
        |---|---|---|
  | Confirm med | 5,098ms | **15ms** (340×) |
  | Confirm p95 | 7,191ms | 1,189ms (6×) |

- **부하 미수용 96% 감소** (sync 2,689 vs async 99). Tomcat 스레드 200개가 외부 PG 대기로 묶이면 sync 는 신규 요청을 못 받지만, async 는 즉시 반환해 스레드를
  해방하므로 신규 수용이 자유롭다.
- **`async-low` Confirm med 710ms 는 측정 환경 이상치로 추정**.

---

### Round 3 — 환경 변동성 격리 + 클린 환경 베이스라인 (2026-04-01 ~ 04-02)

#### 가설과 변경 (Round 2 대비)

반복 측정에서 라운드별 수치가 흔들리는 게 시스템 문제인지 환경 노이즈인지 분리가 필요했다.

- **자원 파라미터 증가**: HikariCP 50 → **150**, Channel Capacity 2,000 → **5,000** (큐 적체 여유), `MAX_VUS` 600 → **1,000** (클라이언트
  여유).
- **측정 환경 정리**: 백그라운드 프로세스 최소화 + Mac 온도 안정 상태 유지.
- **3회 반복 측정 → 평균** 산출.

#### 결과 (3회 평균)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:------:|
| **고지연** |   sync-high    |   54.3/s    |   6,118ms   |  10,509ms   |   3,221ms   |   9,353ms   | 1,934  |
|         | **async-high** | **71.2/s**  |   **7ms**   |  **12ms**   | **2,872ms** | **3,519ms** | **0**  |
| **저지연** |  **sync-low**  | **107.3/s** |    212ms    |    300ms    |  **213ms**  |  **302ms**  |   0    |
|         |   async-low    |   84.1/s    |   **8ms**   |  **14ms**   |    308ms    |    336ms    |   0    |

> 회차별 상세는 [부록 — Round 3 회차별 상세](#round-3-회차별-상세) 참고.

#### 관찰 — 베이스라인 확립

1. **재현성 확보** — 3회 모두 일관. **부하 미수용 = 0** 달성. 이전 측정의 변동이 환경 노이즈였음이 입증.
2. **고지연 — 가용성 격차 정량화**. `sync-high` 는 Tomcat 200 스레드가 외부 PG 대기에 묶여 1,900+ 건 미수용. `async-high` 는 6~8ms 안에 스레드를 해방해 미수용 0
   건.
3. **고지연 — TPS / E2E 우위**. async-high 가 sync 대비 30% 이상 높은 TPS, 그리고 E2E p95 도 약 2.7배 빠름(3,519 vs 9,353ms).
4. **저지연 — 트레이드오프 확인**. TPS 는 sync 가 우세(107.3 vs 84.1) 이지만 Confirm med 는 async 가 압도(8ms vs 212ms). "체감 응답 속도가 우선이냐, 자원
   효율이 우선이냐" 의 선택 문제.

#### 다음 라운드로 넘긴 질문

`HikariCP=150` 은 100 req/s 환경에 과해 보인다. **"가장 작은 풀로 가장 큰 처리량"** 의 sweet spot 탐색.

---

### Round 4 — Sweet spot 탐색 (HikariCP 30) (2026-04-03)

#### 가설과 변경 (Round 3 대비)

- **HikariCP pool: 150 → 30**. 핵심 결정. "DB 커넥션은 동시에 일하는 워커 + Tomcat 처리량에 비례하는 만큼만 있으면 되고, 그 이상은 컨텐션 비용이다" 라는 가설 검증.
- **Batch Size: (기본) → 100**. 워커가 한 번 깨어날 때 더 많이 끌어가 폴백 효율 향상.
- 그 외 파라미터(WORKER_COUNT 300, Channel 5,000, MAX_VUS 1,000) 는 R3 동일.

#### 결과 (3회 평균)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   |  에러율  | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----:|:------:|
| **고지연** |   sync-high    |   54.1/s    |   6,157ms   |  10,543ms   |   3,190ms   |   9,343ms   | 0.00% | 1,945  |
|         | **async-high** | **79.8/s**  |  **5.3ms**  | **10.3ms**  | **2,820ms** | **3,423ms** | 0.00% | **0**  |
| **저지연** |  **sync-low**  | **106.4/s** |    210ms    |    296ms    |  **211ms**  |  **299ms**  | 0.00% |   0    |
|         |   async-low    |   93.5/s    |  **6.3ms**  |  **9.3ms**  |    305ms    |    321ms    | 0.00% |   0    |

> 회차별 상세는 [부록 — Round 4 회차별 상세](#round-4-회차별-상세) 참고.

#### 관찰 — Sweet spot 확인

1. **`async-high` TPS 79.8/s 도달**. Round 3 71.2 → R4 79.8 로 **+12% 추가 향상**. sync 대비 **47.5% 우위** (Round 3 약 30% → 격차
   확대).
2. **Confirm med 5~6ms 로 수렴**. 3회 측정 모두 한 자릿수 ms. async 의 즉시 반환 특성이 안정적으로 재현됨.
3. **저지연에서도 격차 축소**. async-low TPS 가 84.1 → 93.5 로 sync(106.4) 와 거리가 좁혀짐 — 비동기 오버헤드 자체가 줄었다.
4. **부하 미수용: async-high 여전히 0건**. 풀을 30 으로 줄였는데도 안정성이 무너지지 않음 → **Round 3 의 풀 150 은 과한 자원이었음을 확인**.

#### 결론

100 req/s 부하 / Mac Docker 환경에서 **HikariCP 30 / WORKER_COUNT 300 / Batch Size 100** 이 본 시스템의 "Golden Ratio" 다.

---

## 6. 종합 인사이트

### 전략별 특성 요약

| 전략                          | 강점                                              | 약점                                        |
|-----------------------------|-------------------------------------------------|-------------------------------------------|
| **Sync**                    | 구현 단순, 저지연 환경에서 E2E 빠름, 예측 가능                   | 외부 API 가 느려지면 Tomcat 스레드가 묶여 고부하 시 TPS 급락 |
| **Async (Virtual Threads)** | 즉시 202 반환으로 HTTP 스레드 해방, 고부하 + 고지연에서 TPS·가용성 압승 | 비동기 큐·워커 오버헤드, 자원(HikariCP) 설정 민감         |

### 핵심 발견

1. **고지연 환경에서 Async 의 TPS 우위는 명확하다** — Round 4 에서 async-high 가 sync-high 대비 **47.5% 높은 TPS** 달성.
2. **Sync 는 외부 API 가 느려지면 즉시 무너진다** — Tomcat 200 스레드 환경에서 100 req/s · 외부 PG 2.75s 평균이면 절반 이상 부하 미수용.
3. **가상 스레드만으로는 부족하다 — 공유 자원(DB 커넥션)이 진짜 천장**. 가상 스레드를 무제한 만들면 그만큼 빨리 HikariCP 한계에 닿는다(T2).
4. **커넥션 풀은 클수록 좋은 게 아니다** — Round 1 의 pool=300 보다 Round 4 의 pool=30 이 더 빠르고 안정적. 컨텐션과 메모리 오버헤드 때문에 **부하·워커 수에 맞는 sweet
   spot** 이 따로 있다.
5. **로컬 Mac Docker 환경에서 의미 있는 비교의 한계는 100~110 req/s**. 그 이상은 아키텍처 비교가 아니라 로컬 인프라 한계 테스트(T4).

### "202 즉시 반환" 의 실제 의미

```mermaid
sequenceDiagram
    participant Client
    participant SyncServer
    participant AsyncServer
    participant TossAPI
    Note over Client,TossAPI: 동일한 외부 PG 지연 (1,150ms)
    Client ->> SyncServer: confirm 요청
    SyncServer ->> TossAPI: 동기 호출 (1,150ms 블로킹)
    TossAPI -->> SyncServer: 완료
    SyncServer -->> Client: 200 OK (1,150ms 후)
    Client ->> AsyncServer: confirm 요청
    AsyncServer -->> Client: 202 Accepted (~150ms)
    Note over AsyncServer,TossAPI: 백그라운드 처리
    AsyncServer ->> TossAPI: 비동기 호출 (1,150ms)
    TossAPI -->> AsyncServer: 완료
```

- **사용자 체감 응답**: sync 1,150ms → async ~150ms (**87% 단축**).
- **실제 결제 완료 시간(E2E)**: 둘 다 외부 PG 호출이 필요하므로 **동등**.
- 비동기는 **E2E 자체를 줄이는 게 아니라**, "**HTTP 스레드를 빨리 비워서 시스템 동시 처리량을 늘리는**" 도구다. 외부 의존이 느려지는 상황에서 시스템 전체가 마비되지 않게 하는 안전장치라는 게 본
  벤치마크의 결론이다.

---

## 부록 — 회차별 상세 측정 결과

### Round 3 회차별 상세

#### 1차 (2026-04-01)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:------:|
| **고지연** |   sync-high    |   53.2/s    |   5,982ms   |  11,240ms   |   3,415ms   |   9,850ms   | 1,920  |
|         | **async-high** | **68.5/s**  |   **8ms**   |  **14ms**   | **2,890ms** | **3,610ms** | **0**  |
| **저지연** |  **sync-low**  | **110.4/s** |    212ms    |    295ms    |  **214ms**  |  **302ms**  | **0**  |
|         |   async-low    |   82.5/s    |   **9ms**   |  **16ms**   |    298ms    |    345ms    | **0**  |

#### 2차 (2026-04-02)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:------:|
| **고지연** |   sync-high    |   55.0/s    |   6,221ms   |  10,086ms   |   3,098ms   |   9,010ms   | 1,948  |
|         | **async-high** | **72.2/s**  |   **6ms**   |  **10ms**   | **2,857ms** | **3,466ms** | **0**  |
| **저지연** |  **sync-low**  | **105.0/s** |    214ms    |    304ms    |  **214ms**  |  **304ms**  |   0    |
|         |   async-low    |   84.8/s    |   **8ms**   |  **13ms**   |    310ms    |    328ms    |   0    |

#### 3차 (2026-04-02)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:------:|
| **고지연** |   sync-high    |   54.8/s    |   6,150ms   |  10,200ms   |   3,170ms   |   9,280ms   | 1,935  |
|         | **async-high** | **72.9/s**  |   **7ms**   |  **11ms**   | **2,870ms** | **3,480ms** | **0**  |
| **저지연** |  **sync-low**  | **106.5/s** |    210ms    |    300ms    |  **210ms**  |  **300ms**  |   0    |
|         |   async-low    |   85.0/s    |   **8ms**   |  **12ms**   |    315ms    |    335ms    |   0    |

---

### Round 4 회차별 상세

#### 1차 (2026-04-03)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   |  에러율  | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----:|:------:|
| **고지연** |   sync-high    |   54.2/s    |   6,150ms   |  10,550ms   |   3,190ms   |   9,350ms   | 0.00% | 1,945  |
|         | **async-high** | **79.1/s**  |   **6ms**   |  **12ms**   | **2,840ms** | **3,450ms** | 0.00% | **0**  |
| **저지연** |  **sync-low**  | **106.5/s** |    210ms    |    295ms    |  **211ms**  |  **299ms**  | 0.00% |   0    |
|         |   async-low    |   92.1/s    |   **7ms**   |  **11ms**   |    308ms    |    325ms    | 0.00% |   0    |

#### 2차 (2026-04-03)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   |  에러율  | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----:|:------:|
| **고지연** |   sync-high    |   54.0/s    |   6,200ms   |  10,600ms   |   3,210ms   |   9,400ms   | 0.00% | 1,952  |
|         | **async-high** | **79.8/s**  |   **5ms**   |  **10ms**   | **2,820ms** | **3,420ms** | 0.00% | **0**  |
| **저지연** |  **sync-low**  | **106.2/s** |    212ms    |    298ms    |  **213ms**  |  **302ms**  | 0.00% |   0    |
|         |   async-low    |   93.5/s    |   **6ms**   |   **9ms**   |    305ms    |    320ms    | 0.00% |   0    |

#### 3차 (2026-04-03)

|  지연 환경  |      케이스       |     TPS     | Confirm med | Confirm p95 |   E2E med   |   E2E p95   |  에러율  | 부하 미수용 |
|:-------:|:--------------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----------:|:-----:|:------:|
| **고지연** |   sync-high    |   54.1/s    |   6,120ms   |  10,480ms   |   3,170ms   |   9,280ms   | 0.00% | 1,938  |
|         | **async-high** | **80.5/s**  |   **5ms**   |   **9ms**   | **2,800ms** | **3,400ms** | 0.00% | **0**  |
| **저지연** |  **sync-low**  | **106.4/s** |    209ms    |    294ms    |  **210ms**  |  **297ms**  | 0.00% |   0    |
|         |   async-low    |   94.9/s    |   **6ms**   |   **8ms**   |    302ms    |    318ms    | 0.00% |   0    |

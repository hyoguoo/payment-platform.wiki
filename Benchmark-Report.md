# Payment Platform 비동기 결제 전략 벤치마크 보고서

> 최초 작성: 2026-03-28 / 마지막 업데이트: 2026-04-03

> ⚠️ Phase 5 시점 작성: 모놀리스 단일 JVM 환경 측정  
> 본 보고서의 모든 수치는 모놀리스 시점 (Phase 5 비동기 전환 검증) 측정값  
> MSA 분리 (Phase 6) 이후 재측정은 미실시 (재측정 예정)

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

- k6: 부하 생성 클라이언트
- VU (Virtual User, 가상 사용자): k6가 동시에 굴리는 가상 클라이언트
    - 각 VU는 요청을 보내고 응답을 받은 후 다음 요청을 전송
    - VU가 부족하면 목표 부하를 못 채우고 클라이언트 쪽이 병목이 됨
- Tomcat thread (HTTP 처리 스레드): Spring Boot 가 들어온 요청을 처리하는 스레드 (기본 200개)
- HikariCP: DB 커넥션 풀. 동시에 열어둘 수 있는 DB 연결 개수의 상한
- 외부 PG API: 이 벤치마크에서는 실제 결제사 호출 대신 `FakeTossHttpOperator가 sleep을 사용해 응답 지연을 시뮬레이션

### 0.2 측정한 두 전략 (Sync vs Async)

| 전략  |                                  한 줄 정의                                  | 클라이언트 응답 |        외부 PG 호출 시점        |
|:-----:|:----------------------------------------------------------------------------:|:---------------:|:-------------------------------:|
| Sync  |                    외부 PG 호출까지 다 끝내고 200 OK 반환                    |  결제 완료 시   | 요청 처리 중 (HTTP 스레드 점유) |
| Async | DB 에 PENDING 만 적고 202 Accepted 즉시 반환, 백그라운드 워커가 외부 PG 호출 |  즉시 (수 ms)   |  백그라운드 (가상 스레드 워커)  |

### 0.3 케이스 이름 읽는 법

`<전략>-<지연 환경>` 조합으로 4가지를 측정한다.

|    케이스    | 전략  |   외부 PG 응답 지연    |                의도                |
|:------------:|:-----:|:----------------------:|:----------------------------------:|
|  `sync-low`  | Sync  |   100~300ms (저지연)   |     평시 환경에서의 동기 성능      |
| `sync-high`  | Sync  | 2,000~3,500ms (고지연) |    외부 PG 가 느릴 때 동기 한계    |
| `async-low`  | Async |       100~300ms        | 평시 환경에서 비동기 오버헤드 비용 |
| `async-high` | Async |         고지연         |    비동기의 가치가 가장 큰 구간    |

### 0.4 지표 사전

|         지표          |                                                                  설명                                                                   |
|:---------------------:|:---------------------------------------------------------------------------------------------------------------------------------------:|
|          TPS          |                                           초당 처리 완료된 요청 수 (transactions per second)                                            |
|   Confirm med / p95   |                     결제 승인 호출(`POST /confirm`) 단독 응답 시간. checkout 노이즈가 섞이지 않은 순수 confirm 지표                     |
|     E2E med / p95     | end-to-end. 클라이언트 입장에서 결제가 진짜로 끝났다고 확인될 때까지의 시간. async 는 "202 받은 뒤 status 폴링이 DONE 으로 바뀔 때까지" |
|        에러율         |                                                          5xx 또는 timeout 비율                                                          |
| 부하 미수용 (Dropped) |                       가용 VU가 부족해 k6가 보내지 못한 요청 수. HTTP 스레드 점유가 길어지면 다음 요청이 누락됨.                        |

### 0.5 부하 발생 방식

본 벤치마크는 ramping-arrival-rate executor를 사용한다. (시스템이 수용하지 못한 부하는 부하 미수용으로 나타남)

| 시나리오         | executor                           | 역할                                                           |
|------------------|------------------------------------|----------------------------------------------------------------|
| `throughput`     | `ramping-arrival-rate` (목표 부하) | 처리량(TPS) 한계 측정                                          |
| `e2e_under_load` | `constant-vus` (10 VU 별도)        | "부하 중에도 일반 사용자가 결제하면 얼마나 걸리나" 의 E2E 측정 |

```
표의 TPS = throughput 시나리오 confirm 호출 수
        + e2e_under_load 시나리오 confirm 호출 수
        ─────────────────────────────────────────
                     측정 시간(약 140초)
```

### 0.6 자주 나오는 자원 파라미터

|                       이름                        |                                         무엇                                         | 본 보고서에서 변동 폭  |
|:-------------------------------------------------:|:------------------------------------------------------------------------------------:|:----------------------:|
|               `HikariCP pool-size`                |                                  DB 커넥션 풀 상한                                   |        30 ~ 300        |
|                `Tomcat thread max`                |                                HTTP 처리 스레드 상한                                 |       200 (고정)       |
|                  `WORKER_COUNT`                   |                      백그라운드 결제 처리 워커 수 (가상 스레드)                      |       200 ~ 500        |
|                `Channel Capacity`                 |                      메모리 큐 크기 (HTTP 스레드 → 워커 전달용)                      |     2,000 ~ 5,000      |
|                   `Batch Size`                    |                          워커 한 번에 끌어가는 PENDING 건수                          |        50 ~ 100        |
|          `MAX_VUS` / `PRE_ALLOCATED_VUS`          |                      k6 가 굴릴 가상 사용자 상한 / 사전 할당량                       | 400 ~ 1,500 / 50 ~ 200 |
| `Virtual Threads (VT)` vs `Platform Threads (PT)` | Java 21 가상 스레드 사용 여부. 본 보고서에서 Tomcat 은 PT 고정, async 워커만 VT 사용 |           —            |

---

## 1. 목표

외부 PG 결제 확인 플로우를 Sync / Async 두 전략으로 구현하고, 동일한 부하 조건에서 처리량 (TPS) · 응답 시간 · 안정성의 차이를 정량 비교한다.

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

클라이언트가 외부 PG 응답까지 블로킹되면서, 그동안 Tomcat 스레드 하나가 계속 점유하게 된다.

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

DB 쓰기만 하고 즉시 202 반환하고, HTTP 스레드는 곧바로 다음 요청을 받을 수 있다.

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

---

## 4. 시행착오 기록

각 항목은 [현상 → 원인 → 해결 → 결과] 순서로 정리했다.

---

### T1 — 백그라운드 워커 폴링 주기가 커서 e2e 지연

- 현상: `async-low` 의 E2E p95 가 14,905ms
    - 외부 PG 응답이 200ms 수준인데 결제 완료까지 15초가 걸리는 비정상적인 수치
- 원인: 백그라운드 워커가 5초 주기로 PENDING 을 픽업하는 구조

  ```
  e2e ≈ 워커 다음 폴링까지 대기(0~5,000ms) + 외부 PG 응답(~200ms)
       = 최대 5,200ms 이상 → p95 가 10초대로 튐
  ```

- 해결: TX 커밋 이벤트로 워커를 깨우는 `AsyncImmediateEventHandler` 도입
    - PENDING 적재 직후 외부 PG 호출이 시작되도록 변경
- 결과: E2E p95 14,905ms → 1,417ms (90% 단축)

---

### T2 — 비동기에서 DB 커넥션 풀이 폭발

- 현상: `async-high` 에러율 80%, TPS ≈ 0

```mermaid
graph TD
    A["결제 승인 요청<br/>(202 즉시 반환이라 매우 빠름)"]
    A --> B["ImmediateEventHandler 동시 실행<br/>(각각 외부 PG 800~1,500ms 대기)"]
    B --> C["각 핸들러: IN_FLIGHT 선점 + DONE 마킹<br/>= DB 커넥션 점유"]
    C --> D["HikariCP 30개 한계 도달"]
    D --> E["신규 결제 승인 요청도 DB 커넥션 대기<br/>→ HikariCP timeout"]
    E --> F["에러율 80%, TPS≈0"]
```

- 해석: 빠른 202 반환이 오히려 독이 되어 백그라운드 처리가 폭주
    - 백프레셔 (backpressure) 가 없는 비동기 아키텍처의 전형적 한계
    - 단순히 비동기로 만든다고 해결되지 않고, 워커 동시성 + DB 커넥션 풀의 균형 조절 필요

---

### T3 — `setConcurrencyLimit` 적용 시 HTTP 스레드 블로킹

- 현상: T2 의 HikariCP 폭주를 막기 위해 `SimpleAsyncTaskExecutor.setConcurrencyLimit(N)` 도입
    - 부하 미수용이 10,000+ 건 폭증
- 원인: `ConcurrencyThrottleSupport` 는 슬롯 부족 시 호출 스레드를 `await()` 로 직접 블로킹
    - AFTER_COMMIT 훅을 실행 중인 HTTP 플랫폼 스레드가 워커 슬롯 대기에 묶이면서 HTTP 응답이 지연

```java
void example() {
    // Spring ConcurrencyThrottleSupport 내부
    while (concurrencyCount >= concurrencyLimit) {
        concurrencyCondition.await();   // ← 호출 스레드 블로킹
    }
}
```

스레드 수를 늘리면 HikariCP 폭주가 재현되고, 줄이면 HTTP 스레드가 더 자주 묶이는 현상이 발생했다.

- 해결: `@Async` 자체를 제거하고 `LinkedBlockingQueue(PaymentConfirmChannel)` + 가상 스레드 Worker 구조로 전환
    - AFTER_COMMIT 훅은`channel.offer()` 한 줄 (비블로킹)만 수행하고 즉시 반환
    - 별도 Worker 가상 스레드 풀이 채널을 소비해 외부 PG 호출과 DB 쓰기를 분리 수행
- 결과: HTTP 스레드 비블로킹 + 워커 동시성 명시 제어 동시 달성

---

### T4 — 부하 200 req/s 에서 DB 포화 추정으로 부하 하향

- 현상: 200 req/s 부하에서 `sync-high` HTTP p95=9,482ms, `async-high` HTTP p95=9,318ms
    - async 는 즉시 202 반환이라 짧아야 하는데 sync 와 거의 동일한 9초
- 진단 (가설): async confirm 자체는 빠를 텐데 두 전략의 응답 시간이 같다는 건 confirm 외부 공통 경로 (checkout)에서 지연이 발생 추정
    - checkout 은 외부 PG 호출 없이 DB write 위주라 DB 포화 가설을 세움

  ```
  iteration 1회 ≈ checkout(DB write 위주) + confirm(DB write) ≈ 6 ops 추정
  200 req/s × ~6 ops = 1,200 DB ops/s

  Mac Docker MySQL (VirtioFS I/O 레이어) 일반 처리 한계 ~1,000~2,000 ops/s
  → 200 req/s 가 한계점 부근에 진입한 것으로 추정
  ```

- 행동 검증: 부하를 100 req/s 로 낮춰 재측정 (Round 2)
    - async-high Confirm med 9초 → 15ms 로 회귀

---

## 5. 측정 히스토리

> 시행착오를 통해 측정 환경을 정제한 뒤, 의미 있는 비교가 가능한 베이스라인부터 sweet spot 까지 4 단계로 진행했다.

---

### Round 1 — 초기 측정에서 구조적 한계 발견 (2026-03-30)

#### 가설과 변경

처음엔 클라이언트 부하 천장을 일부러 높게 잡고 시스템 거동을 관찰했다.

- 부하 단계: 100 → 300 → 600 req/s
- VU: `PRE_ALLOCATED_VUS=200`, `MAX_VUS=1,500` (초기 400으로는 클라이언트 측 병목이 발생해 증설)
- HikariCP pool: 300 (크게 잡음)
- 외부 PG 고지연: 800~1,500ms

#### 결과

| 케이스          | TPS   | HTTP med | HTTP p95 | E2E med | E2E p95 | 에러율 | 부하 미수용 |
|-----------------|-------|----------|----------|---------|---------|--------|-------------|
| sync-low        | 110.8 | 2,796ms  | 6,727ms  | 272ms   | 1,150ms | 0%     | 7,008       |
| sync-high       | 96.7  | 4,144ms  | 6,557ms  | 1,309ms | 5,939ms | 0.007% | 7,373       |
| async-low (VT)  | 23.3  | 77ms     | 60,202ms | 547ms   | 5,984ms | 5.7%   | 10,423      |
| async-high (VT) | 70.7  | 246ms    | 8,228ms  | 1,370ms | 3,492ms | 0.22%  | 6,537       |

---

### Round 2 — 아키텍처 전환 + 핵심 차이 첫 정량 확인 (2026-03-31)

#### 가설과 변경 (Round 1 대비)

Round 1 의 핵심 문제는 비동기 폭주. 그래서 구조와 측정을 동시에 바꿨다.

- 아키텍처 전환 (T3 해결안): HTTP 스레드는 채널에 `offer` 만 하고 즉시 반환 + 외부 PG 호출은 별도 워커 풀이 채널에서 꺼내 처리
- 고지연: 2,000~3,500ms 로 강화
- 메트릭 분리: `confirm_ms` / `checkout_ms` Trend 도입
    - checkout 노이즈가 confirm 분석에 섞이지 않도록 분리

| 항목               | 값                                          |
|--------------------|---------------------------------------------|
| Ramp stages        | 20 → 100 → 100 req/s                        |
| HikariCP pool-size | 50                                          |
| WORKER_COUNT       | 300                                         |
| 메트릭             | `confirm_ms` Trend (순수 confirm 응답 시간) |

#### 결과

| 케이스     | TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 에러율 | 부하 미수용 |
|------------|-------|-------------|-------------|---------|---------|--------|-------------|
| sync-high  | 57.7  | 5,098ms     | 7,191ms     | 3,252ms | 6,773ms | 0.00%  | 2,689       |
| async-high | 64.4  | 15ms        | 1,189ms     | 3,361ms | 5,812ms | 0.02%  | 99          |
| sync-low   | 112.0 | 262ms       | 2,000ms     | 238ms   | 353ms   | 0.00%  | 179         |
| async-low  | 74.0  | 710ms       | 2,935ms     | 326ms   | 2,978ms | 0.00%  | 298         |

---

### Round 3 — 환경 변동성 격리 + 클린 환경 베이스라인 (2026-04-01 ~ 04-02)

#### 가설과 변경 (Round 2 대비)

반복 측정에서 라운드별 수치가 흔들리는 게 시스템 문제인지 환경 노이즈인지 분리가 필요했다.

- 자원 파라미터 증가: HikariCP 50 → 150, Channel Capacity 2,000 → 5,000 (큐 적체 여유) / `MAX_VUS` 600 → 1,000 (클라이언트 여유)
- 측정 환경 정리: 백그라운드 프로세스 최소화 + Mac 온도 안정 상태 유지
- 3회 반복 측정 → 평균 산출

#### 결과 (3회 평균)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:-----------:|
|  고지연   | sync-high  | 54.3/s  |   6,118ms   |  10,509ms   | 3,221ms | 9,353ms |    1,934    |
|           | async-high | 71.2/s  |     7ms     |    12ms     | 2,872ms | 3,519ms |      0      |
|  저지연   |  sync-low  | 107.3/s |    212ms    |    300ms    |  213ms  |  302ms  |      0      |
|           | async-low  | 84.1/s  |     8ms     |    14ms     |  308ms  |  336ms  |      0      |

> 회차별 상세는 [부록 — Round 3 회차별 상세](#round-3-회차별-상세) 참고.

#### 관찰

1. 3회 모두 일관 + 부하 미수용 = 0 달성
    - 이전 측정의 변동이 환경 노이즈 확인
2. `sync-high` 는 Tomcat 200 스레드가 외부 PG 대기에 묶여 1,900+ 건 미수용 / `async-high` 는 6~8ms 안에 스레드를 해방해 미수용 0 건.
3. 고지연 환경에서 async-high 가 sync 대비 30% 이상 높은 TPS, 그리고 E2E p95 도 약 2.7배 빠름 (3,519 vs 9,353ms).
4. 저지연 환경에서 트레이드오프 확인

#### 다음 라운드로 넘긴 질문

`HikariCP=150` 은 100 req/s 환경에 적절치 않은 수치로 판단하여, sweet spot 탐색.

---

### Round 4 — Sweet spot 탐색 (HikariCP 30) (2026-04-03)

#### 가설과 변경 (Round 3 대비)

- HikariCP pool: 150 → 30
    - DB 커넥션은 동시에 일하는 워커 + Tomcat 처리량에 비례하는 만큼만 있으면 되고, 그 이상은 컨텐션 비용이다라는 가설 검증
- Batch Size: (기본) → 100
    - 워커가 한 번 깨어날 때 더 많이 끌어가 폴백 효율 향상
- 그 외 파라미터 (WORKER_COUNT 300, Channel 5,000, MAX_VUS 1,000) 는 R3 동일

#### 결과 (3회 평균)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 에러율 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:------:|:-----------:|
|  고지연   | sync-high  | 54.1/s  |   6,157ms   |  10,543ms   | 3,190ms | 9,343ms | 0.00%  |    1,945    |
|           | async-high | 79.8/s  |    5.3ms    |   10.3ms    | 2,820ms | 3,423ms | 0.00%  |      0      |
|  저지연   |  sync-low  | 106.4/s |    210ms    |    296ms    |  211ms  |  299ms  | 0.00%  |      0      |
|           | async-low  | 93.5/s  |    6.3ms    |    9.3ms    |  305ms  |  321ms  | 0.00%  |      0      |

> 회차별 상세는 [부록 — Round 4 회차별 상세](#round-4-회차별-상세) 참고.

#### 관찰

1. `async-high` TPS 79.8/s 도달
    - Round 3 71.2 → R4 79.8 로 +12% 추가 향상
    - sync 대비 47.5% 우위 (Round 3 약 30% → 격차 확대).
2. Confirm med 5~6ms 로 수렴
3. 저지연에서도 격차 축소
4. 풀을 30 으로 줄였는데도 안정성이 무너지지 않음
    - Round 3 의 풀 150 은 과한 자원이었음을 확인

---

## 6. 종합 인사이트

### 전략별 특성 요약

| 전략                    | 강점                                                                    | 약점                                                         |
|-------------------------|-------------------------------------------------------------------------|--------------------------------------------------------------|
| Sync                    | 구현 단순, 저지연 환경에서 E2E 빠름, 예측 가능                          | 외부 API 가 느려지면 Tomcat 스레드가 묶여 고부하 시 TPS 급락 |
| Async (Virtual Threads) | 즉시 202 반환으로 HTTP 스레드 해방, 고부하 + 고지연에서 TPS·가용성 압승 | 비동기 큐·워커 오버헤드, 자원(HikariCP) 설정 민감            |

### 핵심 발견

1. 고지연 환경에서 Async 의 TPS 우위
2. Sync 는 외부 API 가 느려지면 즉시 성능 저하
3. 가상 스레드만의 공유 자원 과점유 현상
4. 컨텐션과 메모리 오버헤드 때문에 부하·워커 수에 맞는 sweet spot의 존재 확인

---

## 부록 — 회차별 상세 측정 결과

### Round 3 회차별 상세

#### 1차 (2026-04-01)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:-----------:|
|  고지연   | sync-high  | 53.2/s  |   5,982ms   |  11,240ms   | 3,415ms | 9,850ms |    1,920    |
|           | async-high | 68.5/s  |     8ms     |    14ms     | 2,890ms | 3,610ms |      0      |
|  저지연   |  sync-low  | 110.4/s |    212ms    |    295ms    |  214ms  |  302ms  |      0      |
|           | async-low  | 82.5/s  |     9ms     |    16ms     |  298ms  |  345ms  |      0      |

#### 2차 (2026-04-02)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:-----------:|
|  고지연   | sync-high  | 55.0/s  |   6,221ms   |  10,086ms   | 3,098ms | 9,010ms |    1,948    |
|           | async-high | 72.2/s  |     6ms     |    10ms     | 2,857ms | 3,466ms |      0      |
|  저지연   |  sync-low  | 105.0/s |    214ms    |    304ms    |  214ms  |  304ms  |      0      |
|           | async-low  | 84.8/s  |     8ms     |    13ms     |  310ms  |  328ms  |      0      |

#### 3차 (2026-04-02)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:-----------:|
|  고지연   | sync-high  | 54.8/s  |   6,150ms   |  10,200ms   | 3,170ms | 9,280ms |    1,935    |
|           | async-high | 72.9/s  |     7ms     |    11ms     | 2,870ms | 3,480ms |      0      |
|  저지연   |  sync-low  | 106.5/s |    210ms    |    300ms    |  210ms  |  300ms  |      0      |
|           | async-low  | 85.0/s  |     8ms     |    12ms     |  315ms  |  335ms  |      0      |

---

### Round 4 회차별 상세

#### 1차 (2026-04-03)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 에러율 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:------:|:-----------:|
|  고지연   | sync-high  | 54.2/s  |   6,150ms   |  10,550ms   | 3,190ms | 9,350ms | 0.00%  |    1,945    |
|           | async-high | 79.1/s  |     6ms     |    12ms     | 2,840ms | 3,450ms | 0.00%  |      0      |
|  저지연   |  sync-low  | 106.5/s |    210ms    |    295ms    |  211ms  |  299ms  | 0.00%  |      0      |
|           | async-low  | 92.1/s  |     7ms     |    11ms     |  308ms  |  325ms  | 0.00%  |      0      |

#### 2차 (2026-04-03)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 에러율 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:------:|:-----------:|
|  고지연   | sync-high  | 54.0/s  |   6,200ms   |  10,600ms   | 3,210ms | 9,400ms | 0.00%  |    1,952    |
|           | async-high | 79.8/s  |     5ms     |    10ms     | 2,820ms | 3,420ms | 0.00%  |      0      |
|  저지연   |  sync-low  | 106.2/s |    212ms    |    298ms    |  213ms  |  302ms  | 0.00%  |      0      |
|           | async-low  | 93.5/s  |     6ms     |     9ms     |  305ms  |  320ms  | 0.00%  |      0      |

#### 3차 (2026-04-03)

| 지연 환경 |   케이스   |   TPS   | Confirm med | Confirm p95 | E2E med | E2E p95 | 에러율 | 부하 미수용 |
|:---------:|:----------:|:-------:|:-----------:|:-----------:|:-------:|:-------:|:------:|:-----------:|
|  고지연   | sync-high  | 54.1/s  |   6,120ms   |  10,480ms   | 3,170ms | 9,280ms | 0.00%  |    1,938    |
|           | async-high | 80.5/s  |     5ms     |     9ms     | 2,800ms | 3,400ms | 0.00%  |      0      |
|  저지연   |  sync-low  | 106.4/s |    209ms    |    294ms    |  210ms  |  297ms  | 0.00%  |      0      |
|           | async-low  | 94.9/s  |     6ms     |     8ms     |  302ms  |  318ms  | 0.00%  |      0      |

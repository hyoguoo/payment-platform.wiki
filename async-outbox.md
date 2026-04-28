# 비동기 Outbox & 가상 스레드 기반 결제 플로우

> Phase 5 · 비동기 결제 아키텍처 전환

> ⚠️ **Phase 5 시점 — 이후 진화함**: 본문은 모놀리스 시점 `PaymentConfirmChannel` (LinkedBlockingQueue + 가상 스레드 워커) 패턴을 다룬다. MSA 분리 후 payment-service 는 Kafka 양방향 코레오그래피 + `payment_outbox` 4상태 머신으로 재구성됐고, in-memory channel 패턴은 pg-service 의 `PgOutboxChannel` 에만 유지된다. Outbox 3 모델 (payment / pg / stock) 비교는 [outbox-pattern](outbox-pattern), 토픽 카탈로그와 코레오그래피는 [event-driven-choreography](event-driven-choreography) 참고.

---

## 문제 배경

동기 전략에서는 HTTP 스레드가 Toss API 응답을 기다리는 동안 블로킹된다.

```
[HTTP Thread]
  accept request
  TX1: DB write
  → Toss API (100ms ~ 3,500ms 대기) ← 스레드 블로킹
  TX2: DB write
  return response
```

Toss API 지연이 길수록 동시에 블로킹되는 스레드 수가 증가한다.
Tomcat 스레드 풀(기본 200개)이 포화되면 신규 요청을 받지 못하고 대기 큐가 쌓인다.

고지연 환경(2~3.5초) 실측에서 Sync 전략은 TPS 54.1, 요청 유실 1,945건이 발생했다.

---

## 아키텍처 전환

### Outbox 패턴

결제 확인 요청을 받으면 즉시 `PaymentOutbox(PENDING)`을 DB에 기록하고 202를 반환한다.
실제 Toss API 호출은 별도 워커가 비동기로 처리한다.

```mermaid
flowchart TD
    classDef client fill: #FFFFFF, stroke: #333, color: #000
    classDef process fill: #E1F5FF, stroke: #0078D4, color: #000
    classDef tx fill: #FFF2CC, stroke: #D79B00, color: #000
    classDef worker fill: #E8F5E9, stroke: #2E7D32, color: #000
    classDef fallback fill: #FADAD8, stroke: #B85450, color: #000
    classDef response fill: #F5F5F5, stroke: #333, color: #000
    Client(["클라이언트"]):::client

    subgraph Outbox["Async 전략 (기본값)"]
        O1["결제 승인 요청 (confirm 호출)"]:::process
        O2["단일 트랜잭션 실행 (재고 감소 및 Outbox 기록)"]:::tx
        O3(["202 Accepted 응답 및 HTTP 스레드 즉시 해방"]):::response
        O4["커밋 후 이벤트 발행 (AFTER_COMMIT)"]:::process
        O5["워커 채널에 주문 ID 전달 (비블로킹)"]:::process

        subgraph Workers["실시간 비동기 워커 (Virtual Thread)"]
            W1["채널 데이터 수신 대기 (Blocking wait)"]:::worker
            W2["워커 작업 선점 (Locking)"]:::tx
            W3["Toss API 호출 (HTTP 스레드와 분리된 환경)"]:::worker
            W4["최종 상태 완료 처리 (Event 및 Outbox DONE)"]:::tx
        end

        OFB["폴링 폴백 워커 (서버 재시작 또는 큐 포화 시 복구용)"]:::fallback
        O1 --> O2 --> O3
        O2 --> O4 --> O5
        O5 -->|" offer() true "| W1
        O5 -->|" offer() false (큐 가득 참) "| OFB
        W1 --> W2 --> W3 --> W4
    end

    Client --> O1
```

---

## @Async에서 Channel로의 진화 — Round 1 vs Round 2

### Round 1 — @Async + @TransactionalEventListener

초기 구현에서는 `@Async`와 `@TransactionalEventListener(AFTER_COMMIT)` 조합으로 비동기 처리를 시도했다.
그러나 이 방식은 HTTP 요청 스레드가 이벤트 처리를 직접 실행하기 때문에, 고부하 시 DB 커넥션 풀이 고갈되는 문제가 재현됐다.

| 문제        | 원인                                     |
|-----------|----------------------------------------|
| DB 커넥션 고갈 | HTTP 스레드가 이벤트 핸들러까지 실행, 커넥션 점유 시간 증가   |
| 스레드 경합    | 동일 스레드 풀(Tomcat)에서 HTTP 요청과 비동기 처리가 경쟁 |
| 배압 제어 불가  | 요청 급증 시 무제한으로 비동기 작업이 생성되어 시스템 과부하     |

### Round 2 — LinkedBlockingQueue 채널

`@Async`를 제거하고 `LinkedBlockingQueue` 기반 `PaymentConfirmChannel`로 전환했다.
HTTP 스레드와 워커 스레드를 물리적으로 분리하여 커넥션 경합 문제를 해결했다.

```mermaid
flowchart LR
    classDef http fill: #E1F5FF, stroke: #0078D4, color: #000
    classDef channel fill: #FFF2CC, stroke: #D79B00, color: #000
    classDef worker fill: #E8F5E9, stroke: #2E7D32, color: #000

    subgraph Round1["Round 1 — @Async"]
        direction TB
        H1["HTTP Thread"]:::http
        H1 -->|" @Async 실행 "| A1["이벤트 핸들러\n(같은 스레드 풀)"]:::http
        A1 --> D1["DB 커넥션 점유\n+ Toss API 블로킹"]:::http
    end

    subgraph Round2["Round 2 — Channel"]
        direction TB
        H2["HTTP Thread"]:::http
        H2 -->|" offer() 즉시 반환 "| CH["PaymentConfirmChannel\nLinkedBlockingQueue"]:::channel
        CH -->|" take() 블로킹 대기 "| W2["OutboxImmediateWorker\n(별도 VT 스레드)"]:::worker
        W2 --> D2["DB + Toss API\n(HTTP 스레드와 분리)"]:::worker
    end
```

---

## PaymentConfirmChannel — 채널 구현 상세

`PaymentConfirmChannel`은 `LinkedBlockingQueue<String>`을 래핑한 컴포넌트로, HTTP 스레드와 워커 스레드 사이의 비동기 핸드오프를 담당한다.

### 핵심 설정

| 설정 키                             | 기본값    | 벤치마크 값 | 역할                            |
|----------------------------------|--------|--------|-------------------------------|
| `outbox.channel.capacity`        | 2,000  | 5,000  | `LinkedBlockingQueue` 최대 용량   |
| `outbox.channel.worker-count`    | 200    | 300    | `OutboxImmediateWorker` 스레드 수 |
| `outbox.channel.virtual-threads` | `true` | `true` | 워커 스레드를 가상 스레드로 생성할지 여부       |

### offer/take 동작

```
[HTTP Thread — OutboxImmediateEventHandler]
  channel.offer(orderId)
  ├─ 큐 여유 있음 → true 반환, 즉시 리턴 (비블로킹)
  └─ 큐 가득 참  → false 반환, warn 로그 기록
                   → OutboxWorker(폴링)가 DB에서 PENDING 레코드를 배치로 처리

[Worker Thread — OutboxImmediateWorker]
  channel.take()
  ├─ 큐에 항목 존재 → 즉시 꺼내서 처리
  └─ 큐 비어 있음   → 항목이 들어올 때까지 블로킹 대기
```

`offer()`는 `LinkedBlockingQueue`의 비블로킹 삽입 메서드다. capacity 초과 시 `false`를 반환하며, HTTP 스레드를 절대 블로킹하지 않는다.
`take()`는 블로킹 메서드로, 큐가 비어 있으면 새 항목이 도착할 때까지 워커 스레드가 대기한다. 가상 스레드에서 실행되므로 대기 중 플랫폼 스레드를 점유하지 않는다.

### 모니터링 메트릭

`PaymentConfirmChannel`은 `@PostConstruct`에서 Micrometer `Gauge` 두 개를 등록한다.

| 메트릭                                          | 설명               |
|----------------------------------------------|------------------|
| `payment_confirm_channel_queue_size`         | 현재 큐에 대기 중인 항목 수 |
| `payment_confirm_channel_remaining_capacity` | 큐의 잔여 용량         |

`isNearFull()` 메서드는 잔여 용량이 전체 capacity의 10% 이하일 때 `true`를 반환한다. 알림 임계치로 사용할 수 있다.

---

## ImmediateWorker vs OutboxWorker 역할 분담

두 워커는 동일한 `OutboxProcessingService.process()`를 호출하지만, 트리거 방식과 담당 영역이 다르다.

### 비교

| 항목     | OutboxImmediateWorker        | OutboxWorker                             |
|--------|------------------------------|------------------------------------------|
| 트리거    | `channel.take()` — 채널 수신 즉시  | `@Scheduled(fixedDelay=5000ms)` — 주기적 폴링 |
| 역할     | 정상 경로의 즉시 처리                 | 폴백 처리 + IN_FLIGHT 타임아웃 복구                |
| 스레드    | 가상 스레드 200개 (SmartLifecycle) | 스케줄러 스레드 1개 (parallel 모드 시 VT 병렬)        |
| 처리 대상  | 채널에서 꺼낸 orderId              | DB에서 PENDING 배치 조회 (기본 50건)              |
| 재시도 처리 | 하지 않음 — `nextRetryAt` 우회 위험  | 전담 — `nextRetryAt` 기준 필터링                |

### 재시도를 OutboxWorker에만 위임하는 이유

재시도 건은 `nextRetryAt` 필드에 다음 처리 시각이 설정된다. ImmediateWorker 채널에 재push하면 `nextRetryAt`을 무시하고 즉시 처리되어 백오프 정책이 우회된다. 따라서 재시도
건은 반드시 OutboxWorker가 `findPendingBatch` 쿼리로 `nextRetryAt <= NOW()` 조건을 확인한 후에만 처리한다.

### 처리 흐름 — 정상 경로 vs 폴백 경로

```mermaid
flowchart TD
    classDef http fill: #E1F5FF, stroke: #0078D4, color: #000
    classDef channel fill: #FFF2CC, stroke: #D79B00, color: #000
    classDef immediate fill: #E8F5E9, stroke: #2E7D32, color: #000
    classDef fallback fill: #FADAD8, stroke: #B85450, color: #000
    classDef shared fill: #F3E5F5, stroke: #7B1FA2, color: #000
    CONFIRM["confirm() 커밋 완료"]:::http
    CONFIRM --> HANDLER["OutboxImmediateEventHandler\n@TransactionalEventListener(AFTER_COMMIT)"]:::http
    HANDLER --> OFFER{"channel.offer(orderId)"}:::channel
    OFFER -->|" true "| IMM_TAKE["OutboxImmediateWorker\nchannel.take()"]:::immediate
    IMM_TAKE --> PROCESS["OutboxProcessingService\n.process(orderId)"]:::shared
    OFFER -->|" false (큐 포화) "| LOG["warn 로그 기록"]:::fallback
    POLL["OutboxWorker\n@Scheduled fixedDelay=5s"]:::fallback
    POLL --> RECOVER["Step 0: IN_FLIGHT 타임아웃 복구\n(5분 초과 → PENDING)"]:::fallback
    RECOVER --> BATCH["Step 1: findPendingBatch()\nPENDING 배치 조회"]:::fallback
    BATCH --> PROCESS
    LOG -.->|" 다음 폴링 틱에서 처리 "| POLL
```

---

## 타임아웃 복구 메커니즘

### IN_FLIGHT 5분 초과 → PENDING 복구

워커가 비정상 종료되거나 Toss API 호출이 극단적으로 지연되면, `PaymentOutbox`가 `IN_FLIGHT` 상태에서 영원히 정체할 수 있다.
이를 방지하기 위해 `OutboxWorker`는 매 폴링 틱마다 타임아웃 복구를 수행한다.

| 설정 키                                                | 기본값 | 역할                 |
|-----------------------------------------------------|-----|--------------------|
| `scheduler.outbox-worker.in-flight-timeout-minutes` | 5   | IN_FLIGHT 최대 허용 시간 |

```sql
-- recoverTimedOutInFlightRecords
UPDATE payment_outbox
SET status = 'PENDING'
WHERE status = 'IN_FLIGHT'
  AND in_flight_at < :cutoff -- NOW() - inFlightTimeoutMinutes
```

복구된 레코드는 다음 `findPendingBatch` 호출에서 조회되어 `OutboxProcessingService.process()`로 재처리된다.
`claimToInFlight`의 원자적 선점 덕분에 복구 시점에 실제로 다른 워커가 처리 중이더라도 중복 처리가 발생하지 않는다.

### 복구 시나리오

| 시나리오              | IN_FLIGHT 상태 지속 원인  | 복구 경로                              |
|-------------------|---------------------|------------------------------------|
| 워커 비정상 종료 (OOM 등) | 워커가 처리 완료 전 사라짐     | OutboxWorker 틱 → PENDING 복구 → 재선점  |
| 서버 재시작            | 채널(메모리) 데이터 유실      | OutboxWorker 틱 → PENDING 배치 재처리    |
| Toss API 극단적 지연   | 타임아웃 전에 응답이 돌아오지 않음 | PENDING 복구 후 `claimToInFlight` 재선점 |

---

## 가상 스레드 적용 이유와 효과

### 적용 대상 분리

| 컴포넌트                       | 스레드 유형  | 이유                                                                                         |
|----------------------------|---------|--------------------------------------------------------------------------------------------|
| Tomcat (HTTP 수신)           | 플랫폼 스레드 | 벤치마크 프로필에서 `spring.threads.virtual.enabled=false` — HTTP 스레드를 VT로 전환하면 DB 커넥션 풀 경합이 오히려 증가 |
| OutboxImmediateWorker      | 가상 스레드  | `channel.take()`에서 대기하는 동안 플랫폼 스레드를 점유하지 않음. 워커 200~300개를 플랫폼 스레드로 생성하면 OS 스레드 자원 낭비       |
| OutboxWorker (parallel 모드) | 가상 스레드  | `Executors.newVirtualThreadPerTaskExecutor()` — 배치 건별 VT 생성, try-with-resources로 자동 종료     |

### 가상 스레드의 이점

`OutboxImmediateWorker`는 앱 시작 시 `workerCount`개(기본 200개)의 워커 스레드를 생성한다.
각 워커는 `channel.take()`로 블로킹 대기하다가, 항목이 도착하면 Toss API를 호출하고 DB를 업데이트한다.

플랫폼 스레드 200개는 OS 수준의 리소스를 상당히 소모하지만, 가상 스레드는 JVM이 관리하는 경량 스레드이므로 수백 개를 생성해도 오버헤드가 미미하다.
특히 `channel.take()` 대기와 Toss API I/O 대기가 대부분의 시간을 차지하는 이 워커 특성상, 가상 스레드의 캐리어 스레드 양보(mount/unmount) 동작이 정확히 맞아떨어진다.

---

## 채널/워커 설정 요약

### 기본 설정 (`application.yml`)

```yaml
# 채널 설정 (기본값 — @Value 어노테이션 default)
outbox:
  channel:
    capacity: 2000           # LinkedBlockingQueue 최대 용량
    worker-count: 200        # OutboxImmediateWorker 스레드 수
    virtual-threads: true    # 가상 스레드 사용 여부

# 폴백 워커 설정
scheduler:
  outbox-worker:
    fixed-delay-ms: 5000     # 폴링 주기 (ms)
    batch-size: 50           # PENDING 배치 조회 건수
    in-flight-timeout-minutes: 5  # IN_FLIGHT 타임아웃 (분)

# 재시도 정책
payment:
  retry:
    max-attempts: 5          # 최대 재시도 횟수
    backoff-type: FIXED      # FIXED 또는 EXPONENTIAL
```

### 벤치마크 프로필 오버라이드 (`application-benchmark.yml`)

```yaml
outbox:
  channel:
    virtual-threads: true
    worker-count: 300        # 부하 테스트 시 워커 증설
    capacity: 5000           # 큐 용량 확대

scheduler:
  outbox-worker:
    fixed-delay-ms: 2000     # 폴링 주기 단축
    batch-size: 100          # 배치 크기 증가
    parallel-enabled: true   # OutboxWorker 폴백 병렬 처리 활성화
```

---

## 주요 클래스 역할 정리

| 클래스                           | 패키지                                | 역할                                                                 |
|-------------------------------|------------------------------------|--------------------------------------------------------------------|
| `PaymentConfirmChannel`       | `core.channel`                     | `LinkedBlockingQueue` 래핑. `offer()`/`take()` + Micrometer 메트릭      |
| `OutboxImmediatePublisher`    | `payment.infrastructure.publisher` | `ApplicationEventPublisher`로 `PaymentConfirmEvent` 발행              |
| `OutboxImmediateEventHandler` | `payment.listener`                 | `@TransactionalEventListener(AFTER_COMMIT)` — `channel.offer()` 호출 |
| `OutboxImmediateWorker`       | `payment.scheduler`                | `SmartLifecycle` — VT 워커 풀 관리, `channel.take()` → `process()`      |
| `OutboxWorker`                | `payment.scheduler`                | `@Scheduled` — IN_FLIGHT 타임아웃 복구 + PENDING 배치 폴링                   |
| `OutboxProcessingService`     | `payment.scheduler`                | 복구 사이클 공유 처리 로직. `claimToInFlight` → PG 조회 → `RecoveryDecision` 분기 |

---

## 벤치마크 결과 (Round 9 — 최종)

|     네트워크 지연 환경     |    전략     |       TPS       | Confirm 응답 (med) | E2E Latency (med) |     요청 유실     |
|:------------------:|:---------:|:---------------:|:----------------:|:-----------------:|:-------------:|
| **고지연** (2.0~3.5s) |   Sync    |      54.1       |     6,157ms      |      3,190ms      |     1,945     |
| **고지연** (2.0~3.5s) | **Async** | **79.8 (+47%)** |    **5.3ms**     |    **2,820ms**    | **0 (-100%)** |
| **저지연** (0.1~0.3s) | **Sync**  |      106.4      |      210ms       |       211ms       |       0       |
| **저지연** (0.1~0.3s) |   Async   |      93.5       |      6.3ms       |       305ms       |       0       |

고지연 환경에서 Async 전략이 TPS 47% 상승, 요청 유실 100% 감소를 기록했다.
저지연 환경에서는 Sync가 약간 유리한데, Outbox 비동기 처리 오버헤드(채널 offer, DB PENDING 기록)가 추가되기 때문이다.

전체 측정 히스토리와 시행착오는 [Benchmark-Report](Benchmark-Report) 참고.

---

## 설계 결정 요약

| 결정                                                     | 이유                                                 |
|--------------------------------------------------------|----------------------------------------------------|
| `@Async` 제거, `LinkedBlockingQueue` 채널 도입               | HTTP 스레드와 워커 스레드의 물리적 분리로 DB 커넥션 고갈 해결             |
| `offer()` 비블로킹 + `OutboxWorker` 폴백                     | HTTP 응답을 절대 지연시키지 않되, 큐 포화 시에도 누락 없이 처리 보장         |
| 채널 capacity 제한 (기본 2,000)                              | 무제한 큐는 메모리 압박 위험. capacity 초과 시 `false` 반환으로 배압 제어 |
| `OutboxImmediateWorker`에 `SmartLifecycle` 적용           | 앱 시작/종료 시 워커 스레드의 안전한 생명주기 관리                      |
| 재시도는 `OutboxWorker` 전용                                 | ImmediateWorker 채널에 재push하면 `nextRetryAt` 우회 위험    |
| 가상 스레드는 워커에만, Tomcat은 플랫폼 스레드 유지                       | VT 워커는 I/O 대기에 최적화, Tomcat VT는 DB 풀 경합 악화          |
| IN_FLIGHT 5분 타임아웃 복구                                   | 워커 비정상 종료 시 데드 레코드 방지                              |
| Micrometer 큐 모니터링 (`queue_size`, `remaining_capacity`) | 큐 포화 사전 감지, 운영 가시성 확보                              |

---

## 관련 문서

- [결제 상태 관리](state-management) — `PaymentEvent`/`PaymentOutbox` 상태 머신, `RecoveryDecision` 복구 결정 값 객체
- [재시도와 복구](retry-recovery) — `RetryPolicy` 백오프 전략, `claimToInFlight` 원자적 선점, 재고 복구 가드
- 블로그 포스트: [비동기 결제 처리 플로우 구현](https://hyoguoo.github.io/blog/async-payment-flow)

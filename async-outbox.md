# 비동기 Outbox & 가상 스레드 기반 결제 플로우

> Phase 5 · 비동기 결제 아키텍처 전환

> ⚠️ **Phase 5 시점 — 이후 변화**: 본문은 모놀리스 시점 `PaymentConfirmChannel` (LinkedBlockingQueue + 가상 스레드 Worker) 패턴을 다룬다.  
> MSA 분리 후 payment-service 는 Kafka 코레오그래피 + `payment_outbox` 4상태 머신으로 재구성됐고,  
> in-memory channel 패턴은 pg-service 의 `PgOutboxChannel` 에만 유지된다.  
> Outbox 3 모델 (payment / pg / stock) 비교는 [outbox-pattern](outbox-pattern),
> 토픽 카탈로그와 코레오그래피는 [event-driven-choreography](event-driven-choreography) 참고.

---

## 문제 배경

동기 전략에서는 HTTP 스레드가 PG API 응답을 기다리는 동안 블로킹된다.

```
[HTTP Thread]
  accept request
  TX1: DB write
  → PG API (100ms ~ 3,500ms 대기) ← 스레드 블로킹
  TX2: DB write
  return response
```

PG API 지연이 길수록 동시에 블로킹되는 스레드 수가 증가한다.
Tomcat 스레드 풀(기본 200개)이 포화되면 신규 요청을 받지 못하고 대기 큐가 쌓인다.

고지연 환경(2~3.5초) 실측에서 Sync 전략은 TPS 54.1, 요청 유실 1,945건이 발생했다.

---

## 아키텍처 전환

### Outbox 패턴

결제 확인 요청을 받으면 즉시 `PaymentOutbox(PENDING)`을 DB에 기록하고 202를 반환한다.
실제 PG API 호출은 별도 Worker가 비동기로 처리한다.

```mermaid
flowchart TD
    classDef client fill: #FFFFFF,stroke: #333,color: #000
    classDef process fill: #E1F5FF,stroke: #0078D4,color: #000
    classDef tx fill: #FFF2CC,stroke: #D79B00,color: #000
    classDef worker fill: #E8F5E9,stroke: #2E7D32,color: #000
    classDef fallback fill: #FADAD8,stroke: #B85450,color: #000
    classDef response fill: #F5F5F5,stroke: #333,color: #000
    Client(["클라이언트"]):::client

    subgraph Outbox["Async 전략 (기본값)"]
        O1["결제 승인 요청 (confirm 호출)"]:::process
        O2["단일 트랜잭션 실행 (재고 감소 및 Outbox 기록)"]:::tx
        O3(["202 Accepted 응답 및 HTTP 스레드 즉시 해방"]):::response
        O4["커밋 후 이벤트 발행 (AFTER_COMMIT)"]:::process
        O5["Worker 채널에 주문 ID 전달 (비블로킹)"]:::process

        subgraph Workers["실시간 비동기 Worker (Virtual Thread)"]
            W1["채널 데이터 수신 대기 (Blocking wait)"]:::worker
            W2["Worker 작업 선점 (Locking)"]:::tx
            W3["PG API 호출 (HTTP 스레드와 분리된 환경)"]:::worker
            W4["최종 상태 완료 처리 (Event 및 Outbox DONE)"]:::tx
        end

        OFB["폴링 폴백 Worker (서버 재시작 또는 큐 포화 시 복구용)"]:::fallback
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
HTTP 스레드와 Worker 스레드를 물리적으로 분리하여 커넥션 경합 문제를 해결했다.

```mermaid
flowchart LR
    classDef http fill: #E1F5FF,stroke: #0078D4,color: #000
    classDef channel fill: #FFF2CC,stroke: #D79B00,color: #000
    classDef worker fill: #E8F5E9,stroke: #2E7D32,color: #000

    subgraph Round1["Round 1 — @Async"]
        direction TB
        H1["HTTP Thread"]:::http
        H1 -->|" @Async 실행 "| A1["이벤트 핸들러\n(같은 스레드 풀)"]:::http
        A1 --> D1["DB 커넥션 점유\n+ PG API 블로킹"]:::http
    end

    subgraph Round2["Round 2 — Channel"]
        direction TB
        H2["HTTP Thread"]:::http
        H2 -->|" offer() 즉시 반환 "| CH["PaymentConfirmChannel\nLinkedBlockingQueue"]:::channel
        CH -->|" take() 블로킹 대기 "| W2["OutboxImmediateWorker\n(별도 VT 스레드)"]:::worker
        W2 --> D2["DB + PG API\n(HTTP 스레드와 분리)"]:::worker
    end
```

---

## PaymentConfirmChannel — 채널 구현 상세

`PaymentConfirmChannel`은 `LinkedBlockingQueue`을 사용한 컴포넌트로, HTTP 스레드와 Worker 스레드 사이의 비동기 핸드오프를 담당한다.

### 핵심 설정

| 설정 키                             | 값    | 역할                                         |
|----------------------------------|------|--------------------------------------------|
| `outbox.channel.worker-count`    | 300  | Worker 스레드 수 (초기 200 → 상향)                 |
| `outbox.channel.capacity`        | 5000 | `LinkedBlockingQueue` 최대 용량 (초기 2000 → 상향) |
| `outbox.channel.virtual-threads` | true | Worker를 가상 스레드로 생성                         |

#### 값 선정 — 초기값에서 부하테스트로 상향

세 값 모두 처음부터 최종 수치로 박지 않았다. 초기엔 단순한 가정으로 시작했고, 부하테스트에서 한계가 드러난 시점에 늘렸다.

- **`worker-count` 200 → 300**
    - 초기 200: Tomcat 스레드 풀(200) 과 1:1 매칭 — 입력 속도와 take 속도가 같으면 큐가 쌓이지 않을 거란 가정
    - 한계 발견: 80 req/s 부하 측정에서 drain rate ≈ 72.7/s (200 / 2.75s) 가 arrival 80/s 를 따라가지 못해 채널 큐가 서서히 누적
    - 상향: 300 으로 늘려 drain rate 109/s 확보 → 큐 쌓임 해소
- **`capacity` 2000 → 5000**
    - 초기 2000: Tomcat 200 의 약 10배 여유 — 입력 스파이크 흡수에 충분하다고 가정
    - 한계 발견: 부하 150 req/s 시도 라운드에서 큐 쌓임 우려
    - 상향: 5000 으로 늘림. 이후 100 req/s 안정 운영 환경에서도 부하 헤드룸 확보 차원에서 5000 유지
- **`virtual-threads` true**
    - Worker 수가 200 → 300 으로 늘어도 OS 스레드를 점유하지 않으며, 블로킹 대기 동안 캐리어 양보로 자원 부담 0
    - Worker 증설을 무리 없이 받칠 수 있는 전제가 가상 스레드 채택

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
`take()`는 큐가 비어 있으면 새 항목이 도착할 때까지 Worker 스레드가 대기하지만 가상 스레드에서 실행되므로 대기 중 플랫폼 스레드를 점유하지 않는다.

#### Worker의 대기 허용 이유

가상 스레드는 블로킹 대기에 진입할 때 **캐리어(플랫폼) 스레드를 양보(unmount)** 한다.
Worker 300개가 모두 `take`에서 대기 중이어도 OS 스레드 300개를 점유하지 않으며, 다른 작업이 캐리어를 빌려 쓸 수 있다.
큐에 항목이 도착하면 가상 스레드가 다시 캐리어를 잡아(mount) 처리를 재개하기 때문에 블로킹 대기가 큰 문제가 발생하지 않는다.

### 모니터링 메트릭

`PaymentConfirmChannel`은 `@PostConstruct`에서 Micrometer `Gauge` 두 개를 등록한다.

| 메트릭                                          | 설명               |
|----------------------------------------------|------------------|
| `payment_confirm_channel_queue_size`         | 현재 큐에 대기 중인 항목 수 |
| `payment_confirm_channel_remaining_capacity` | 큐의 잔여 용량         |

두 메트릭의 합은 capacity 라 수학적으로는 한쪽만 있어도 충분하지만, `queue_size` 는 절대 사용량 직관성("현재 N건 처리 대기"),
`remaining_capacity` 는 임계 판단(`isNearFull`) 에 직접 쓰여 운영자가 양쪽 관점에서 알림을 걸 수 있게 둘 다 노출한다.

`isNearFull()` 메서드는 잔여 용량이 전체 capacity의 10% 이하일 때 `true`를 반환하여 알림 임계치로 사용했다.

---

## ImmediateWorker vs OutboxWorker 역할 분담

두 Worker는 동일한 복구 사이클 (`OutboxProcessingService`)을 호출하지만, 트리거 방식과 담당 영역이 다르다.

### 비교

| 항목     | OutboxImmediateWorker        | OutboxWorker                             |
|--------|------------------------------|------------------------------------------|
| 트리거    | `channel.take()` — 채널 수신 즉시  | `@Scheduled(fixedDelay=5000ms)` — 주기적 폴링 |
| 역할     | 정상 경로의 즉시 처리                 | 폴백 처리 + IN_FLIGHT 타임아웃 복구                |
| 스레드    | 가상 스레드 300개 (SmartLifecycle) | 스케줄러 스레드 1개                              |
| 처리 대상  | 채널에서 꺼낸 orderId              | DB에서 PENDING 배치 조회 (100건)                |
| 재시도 처리 | 최초 시도로 해당 없음                 | 전담 — `nextRetryAt` 기준 필터링                |

### 재시도를 OutboxWorker에만 위임하는 이유

재시도 건은 `nextRetryAt` 필드에 다음 처리 시각이 설정된다. ImmediateWorker 채널에 재push하면 `nextRetryAt`을 무시하고 즉시 처리되어 백오프 정책이 우회된다.
따라서 재시도 건은 반드시 OutboxWorker가 PENDING 배치 조회 쿼리에서 `nextRetryAt <= NOW()` 조건을 만족하는 건만 골라낸 뒤에야 처리한다.

### 재시도 트리거

실패한 건은 `nextRetryAt` 시각만 컬럼에 박고 PENDING 상태로 DB에 저장되고, OutboxWorker 가 매 5초 깨어나 시각 만족한 건들을 일괄 복구 시작한다.

```mermaid
flowchart LR
    classDef passive fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    classDef active fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef done fill: #D5F5E3,color: #0E6251,stroke: #28B463

    subgraph Passive["결제 건 — 수동 (DB row 로 누워있음)"]
        R1["Outbox A\nstatus=PENDING\nnextRetryAt=t+5s"]:::passive
        R2["Outbox B\nstatus=PENDING\nnextRetryAt=t+12s"]:::passive
        R3["Outbox C\nstatus=PENDING\nnextRetryAt=t+3s"]:::passive
    end

    subgraph Active["OutboxWorker — 능동 (매 5초 폴링)"]
        Tick["폴링 틱\nt=now"]:::active
        Query["SELECT WHERE PENDING\nAND nextRetryAt <= NOW"]:::active
        Tick --> Query
    end

    Passive -.->|" 시각 만족한 건만 "| Query
    Query --> Batch["일괄 batch 처리\n(batch-size=100)"]:::done
```

- 결제 건마다 개별 타이머가 도는 게 아니라, **DB row 의 시각 컬럼 + Worker 폴링** 두 메커니즘 합으로 retry 시도
- 폴링 주기(5s) 가 곧 retry 트리거의 시간 해상도. `nextRetryAt` 가 폴링 주기보다 짧은 백오프는 의미 없음
- 한 결제 건 한도 도달 시간 = `(시도 시간 + 5s 백오프 + 0~5s 폴링) × 4` ≈ 약 20~40s

### FIXED 5s 선정 이유

FIXED 백오프는 재시도가 한꺼번에 몰릴 수 있으나, 우선 시스템 부하 규모에서 몰림 자체가 만들어지지 않는다 판단하여 지수 백오프 전략을 선택하지 않았다.

|        항목        |                 값                  |
|:----------------:|:----------------------------------:|
|    최종 벤치마크 부하    |        100 req/s (고지연 케이스)         |
|  PG 5xx 실패율 가정   |                 5%                 |
| retry 진입 — 5초 누적 |   100 req/s × 5% × 5s ≈ **25건**    |
|    batch-size    | **100** — 5초 누적분이 한 폴링 틱에 모두 처리 가능 |

즉 retry 가 일제히 같은 시각에 발사돼도 batch 한 번에 비워지고, PG 측 부하 스파이크는 `100 req/s × 5%` = 5 req/s 수준에 한정된다.
우선은 5s 간격이 단순성 / 운영 예측성 / 빠른 결제 처리 부분에서 더 유리하다고 판단했으며, 더 높은 트래픽을 목표로 할 때에 지수 백오프 전략을 고려해볼 예정이다.

### 처리 흐름 — 정상 경로 vs 폴백 경로

```mermaid
flowchart TD
    classDef http fill: #E1F5FF,stroke: #0078D4,color: #000
    classDef channel fill: #FFF2CC,stroke: #D79B00,color: #000
    classDef immediate fill: #E8F5E9,stroke: #2E7D32,color: #000
    classDef fallback fill: #FADAD8,stroke: #B85450,color: #000
    classDef shared fill: #F3E5F5,stroke: #7B1FA2,color: #000
    CONFIRM["결제 승인 트랜잭션 커밋"]:::http
    CONFIRM --> HANDLER["OutboxImmediateEventHandler\n@TransactionalEventListener(AFTER_COMMIT)"]:::http
    HANDLER --> OFFER{"채널에 orderId 비블로킹 적재"}:::channel
    OFFER -->|" 적재 성공 "| IMM_TAKE["OutboxImmediateWorker\n채널 수신 대기"]:::immediate
    IMM_TAKE --> PROCESS["OutboxProcessingService\n복구 사이클 실행"]:::shared
    OFFER -->|" 적재 실패 (큐 포화) "| LOG["warn 로그 기록"]:::fallback
    POLL["OutboxWorker\n@Scheduled fixedDelay=5s"]:::fallback
    POLL --> RECOVER["Step 0: IN_FLIGHT 타임아웃 복구\n(5분 초과 → PENDING)"]:::fallback
    RECOVER --> BATCH["Step 1: PENDING 배치 조회"]:::fallback
    BATCH --> PROCESS
    LOG -.->|" 다음 폴링 틱에서 처리 "| POLL
```

---

## 타임아웃 복구 메커니즘

### IN_FLIGHT 5분 초과 → PENDING 복구

`PaymentOutbox`의 `IN_FLIGHT` 상태는 Worker가 PG 호출 중인 race window 를 명시적으로 표현하는 보조 상태다.
PENDING → DONE 직접 전환을 허용하면 Worker가 PG 호출 도중 사망했을 때 그 행이 PENDING 으로 보여 다른 Worker가 즉시 재픽업 → PG 중복 호출 위험이 생긴다.
IN_FLIGHT 가 끼어 있으면 타임아웃이 지나야 PENDING 으로 복귀하므로 Worker 사망 시점과 재픽업 시점 사이에 안전 윈도우가 만들어진다.

Worker 비정상 종료 또는 PG API 극단적 지연으로 `IN_FLIGHT` 가 영원히 정체하는 것을 막기 위해, `OutboxWorker`는 매 폴링 틱마다 타임아웃 복구를 수행한다.

| 설정 키                                                | 값 | 역할 / 근거                                                                      |
|-----------------------------------------------------|---|------------------------------------------------------------------------------|
| `scheduler.outbox-worker.in-flight-timeout-minutes` | 5 | IN_FLIGHT 최대 허용 시간. PG API 최장 응답(3.5s) 의 약 100배 안전 마진 — 정상 5분 도달은 Worker 사망뿐 |

```sql
-- IN_FLIGHT 타임아웃 복구 쿼리
UPDATE payment_outbox
SET status = 'PENDING'
WHERE status = 'IN_FLIGHT'
  AND in_flight_at < :cutoff -- NOW() - inFlightTimeoutMinutes
```

복구된 레코드는 다음 PENDING 배치 조회에서 다시 픽업되어 복구 사이클로 재처리된다.
IN_FLIGHT 원자적 선점 방식 덕분에 복구 시점에 실제로 다른 Worker가 처리 중이더라도 중복 처리가 발생하지 않는다.

### 복구 시나리오

| 시나리오                  | IN_FLIGHT 상태 지속 원인  | 복구 경로                                  |
|-----------------------|---------------------|----------------------------------------|
| Worker 비정상 종료 (OOM 등) | Worker가 처리 완료 전 사라짐 | OutboxWorker 틱 → PENDING 복구 → 재선점      |
| 서버 재시작                | 채널(메모리) 데이터 유실      | OutboxWorker 틱 → PENDING 배치 재처리        |
| PG API 극단적 지연         | 타임아웃 전에 응답이 돌아오지 않음 | IN_FLIGHT → PENDING 복구 후 IN_FLIGHT 재선점 |

---

## 가상 스레드 적용 이유와 효과

### 적용 대상 분리

| 컴포넌트                       | 스레드 유형  | 이유                                                                                            |
|----------------------------|---------|-----------------------------------------------------------------------------------------------|
| Tomcat (HTTP 수신)           | 플랫폼 스레드 | 벤치마크 프로필에서 `spring.threads.virtual.enabled=false` — HTTP 스레드를 VT로 전환하면 DB 커넥션 풀 경합이 오히려 증가 가능 |
| OutboxImmediateWorker      | 가상 스레드  | `channel.take()`에서 대기하는 동안 플랫폼 스레드를 점유하지 않음. Worker 300개를 플랫폼 스레드로 생성하면 OS 스레드 자원 낭비          |
| OutboxWorker (parallel 모드) | 가상 스레드  | `Executors.newVirtualThreadPerTaskExecutor()` — 배치 건별 VT 생성, try-with-resources로 자동 종료        |

### 가상 스레드의 이점

`OutboxImmediateWorker`는 앱 시작 시 `workerCount`개(300개)의 Worker 스레드를 생성한다.
각 Worker는 `channel.take()`로 블로킹 대기하다가, 항목이 도착하면 PG API를 호출하고 DB를 업데이트한다.

플랫폼 스레드 300개는 1MB 기본 스택을 각각 예약해 약 300MB의 주소 공간을 차지하고, Worker 수가 늘면 같은 비율로 선형 증가한다.
가상 스레드는 힙 위의 경량 객체로 시작 스택이 kB 단위이며, 블로킹 대기 동안 캐리어(플랫폼) 스레드를 양보하므로 실제 OS 스레드 점유는 캐리어 풀 크기(보통 CPU 코어 수)에 한정된다.
`channel.take()` 대기와 PG API I/O 대기가 대부분의 시간을 차지하는 이 Worker 특성상, 캐리어 양보(mount/unmount) 동작이 정확히 맞아떨어진다.

---

## 채널/Worker 설정 요약

### 기본 설정 (`application.yml`)

```yaml
# 채널 설정 (최종 벤치마크 검증 값)
outbox:
  channel:
    capacity: 5000           # 100 req/s 고지연 부하 무손실 처리 (Dropped=0) 검증
    worker-count: 300        # 입력 부하를 따라잡는 take 속도 검증 (큐 쌓임 없음)
    virtual-threads: true    # 캐리어 양보 동작으로 OS 스레드 점유 0

# 폴백 Worker 설정
scheduler:
  outbox-worker:
    fixed-delay-ms: 5000     # 부하테스트 폴백 트리거 적정 주기 검증 (IN_FLIGHT 타임아웃의 1/60)
    batch-size: 100          # 부하테스트에서 처리량 / row lock 점유 균형 최적치 도출
    in-flight-timeout-minutes: 5  # PG API 최장 응답(3.5s) 감안, 더 낮은 수치도 고려 가능

# 재시도 정책
payment:
  retry:
    max-attempts: 5          # PG 5xx 짧은 outage 회복 시간 안에서 충분
    backoff-type: FIXED      # 단일 건 retry라 재시도 몰림 분산 효과 불필요. EXPONENTIAL 후반 대기(16s, 32s)는 복구 후 추가 지연만 누적
```

위 설정으로 부하테스트 최종 측정에서 `async-high` TPS **79.8**/s (Sync 대비 +47.5%), Confirm med **5.3ms**, Dropped **0** 달성.

---

## 주요 클래스 역할 정리

| 클래스                           | 패키지                                | 역할                                                                 |
|-------------------------------|------------------------------------|--------------------------------------------------------------------|
| `PaymentConfirmChannel`       | `core.channel`                     | `LinkedBlockingQueue` 래핑. `offer()`/`take()` + Micrometer 메트릭      |
| `OutboxImmediatePublisher`    | `payment.infrastructure.publisher` | `ApplicationEventPublisher`로 `PaymentConfirmEvent` 발행              |
| `OutboxImmediateEventHandler` | `payment.listener`                 | `@TransactionalEventListener(AFTER_COMMIT)` — `channel.offer()` 호출 |
| `OutboxImmediateWorker`       | `payment.scheduler`                | `SmartLifecycle` — VT Worker 풀 관리, 채널 수신 즉시 복구 사이클 실행              |
| `OutboxWorker`                | `payment.scheduler`                | `@Scheduled` — IN_FLIGHT 타임아웃 복구 + PENDING 배치 폴링                   |
| `OutboxProcessingService`     | `payment.scheduler`                | 복구 사이클 공유 처리 로직. IN_FLIGHT 선점 → PG 조회 → `RecoveryDecision` 분기      |

---

## 벤치마크 결과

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
| `@Async` 제거, `LinkedBlockingQueue` 채널 도입               | HTTP 스레드와 Worker 스레드의 물리적 분리로 DB 커넥션 고갈 해결         |
| `offer()` 비블로킹 + `OutboxWorker` 폴백                     | HTTP 응답을 절대 지연시키지 않되, 큐 포화 시에도 누락 없이 처리 보장         |
| 채널 capacity 제한 (5,000)                                 | 무제한 큐는 메모리 압박 위험. capacity 초과 시 `false` 반환으로 배압 제어 |
| `OutboxImmediateWorker`에 `SmartLifecycle` 적용           | 앱 시작/종료 시 Worker 스레드의 안전한 생명주기 관리                  |
| 재시도는 `OutboxWorker` 전용                                 | ImmediateWorker 채널에 재push하면 `nextRetryAt` 우회 위험    |
| 가상 스레드는 Worker에만, Tomcat은 플랫폼 스레드 유지                   | VT Worker는 I/O 대기에 최적화, Tomcat VT는 DB 풀 경합 악화      |
| IN_FLIGHT 5분 타임아웃 복구                                   | Worker 비정상 종료 시 데드 레코드 방지                          |
| Micrometer 큐 모니터링 (`queue_size`, `remaining_capacity`) | 큐 포화 사전 감지, 운영 가시성 확보                              |

---

## 관련 문서

- [결제 상태 관리](state-management) — `PaymentEvent`/`PaymentOutbox` 상태 머신, `RecoveryDecision` 복구 결정 값 객체
- [재시도와 복구](retry-recovery) — `RetryPolicy` 백오프 전략, IN_FLIGHT 원자적 선점, 재고 복구 가드
- 블로그 포스트: [비동기 결제 처리 플로우 구현](https://hyoguoo.github.io/blog/async-payment-flow)

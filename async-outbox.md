# 비동기 Outbox & 가상 스레드 기반 결제 플로우

> Phase 5 · 비동기 결제 아키텍처 전환

> ⚠️ Phase 5 시점 — 이후 변화: 본문은 모놀리스 시점을 다룸

---

## 문제 배경

동기 전략에서는 HTTP 스레드가 PG API 응답을 기다리며 대기 (블로킹)한다.

```
[HTTP Thread]
  accept request
  TX1: DB write
  → PG API (100ms ~ 3,500ms 대기) ← 스레드 블로킹
  TX2: DB write
  return response
```

1. PG API 지연이 길수록 동시에 블로킹되는 스레드 수가 증가
2. Tomcat 스레드 풀 (기본 200개)이 포화되면 신규 요청을 받지 못하고 요청 처리 불가

결과적으로 고지연 환경 (2~3.5초) 테스트에서 기존 Sync 전략은 TPS 54.1, 요청 유실 1,945건이 발생했다.

---

## 아키텍처 전환

### Outbox 패턴

결제 확인 요청을 받으면 즉시 `PaymentOutbox(PENDING)`을 DB에 기록하고 202를 반환하고, 실제 PG API 호출은 별도 Worker가 비동기로 처리한다.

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

|      문제      |                             원인                             |
|:--------------:|:------------------------------------------------------------:|
| DB 커넥션 고갈 | HTTP 스레드가 이벤트 핸들러까지 실행, 커넥션 점유 시간 증가  |
|  스레드 경합   |  동일 스레드 풀(Tomcat)에서 HTTP 요청과 비동기 처리가 경쟁   |
| 배압 제어 불가 | 요청 급증 시 무제한으로 비동기 작업이 생성되어 시스템 과부하 |

그러나 이 방식은 HTTP 요청 스레드가 이벤트 처리를 직접 실행하므로, 고부하 시 DB 커넥션 풀이 고갈되는 문제가 발생했다.

### Round 2 — LinkedBlockingQueue 채널

`@Async`를 제거하고 `LinkedBlockingQueue` 기반 `PaymentConfirmChannel`로 전환했다.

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

HTTP 스레드와 Worker 스레드를 물리적으로 분리하여 커넥션 경합 문제를 해결할 수 있었다.

---

## PaymentConfirmChannel — 채널 구현 상세

`PaymentConfirmChannel`은 `LinkedBlockingQueue`을 사용한 컴포넌트로, HTTP 스레드와 Worker 스레드 사이의 비동기 핸드오프를 담당한다.

### 핵심 설정

|             설정 키              |  값  |                        역할                        |
|:--------------------------------:|:----:|:--------------------------------------------------:|
|  `outbox.channel.worker-count`   | 300  |         Worker 스레드 수 (초기 200 → 상향)         |
|    `outbox.channel.capacity`     | 5000 | `LinkedBlockingQueue` 최대 용량 (초기 2000 → 상향) |
| `outbox.channel.virtual-threads` | true |            Worker를 가상 스레드로 생성             |

#### 값 선정 — 초기값에서 부하테스트로 상향

세 값 모두 처음부터 고정하지 않고, 단순한 가정으로 시작해 부하 테스트에서 한계가 나타날 때마다 늘려 나갔다.

- **`worker-count` 200 → 300**
    - 초기 200: Tomcat 스레드 풀 (200) 과 1:1 매칭 — 입력 속도와 take 속도가 같으면 큐가 쌓이지 않을 거란 가정
    - 한계 발견: 80 req/s 부하 측정에서 drain rate ≈ 72.7/s (200 / 2.75s) 가 arrival 80/s 를 따라가지 못해 채널 큐가 서서히 누적
    - 상향: 300 으로 늘려 drain rate 109/s 확보 → 큐 쌓임 해소
- **`capacity` 2000 → 5000**
    - 초기 2000: Tomcat 200 의 약 10배 여유 — 입력 스파이크 흡수에 충분하다고 가정
    - 한계 발견: 부하 150 req/s 시도 라운드에서 큐 쌓임 우려
    - 상향: 5000 으로 늘림. 이후 100 req/s 안정 운영 환경에서도 부하 헤드룸 확보 차원에서 5000 유지
- **`virtual-threads` true**
    - Worker 수가 200 → 300 으로 늘어도 OS 스레드를 점유하지 않으며, 블로킹 대기 동안 캐리어 양보로 자원 부담 0
    - 가상 스레드를 도입했기 때문에 자원 부담 없이 Worker 수 증설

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

- `offer()`: `LinkedBlockingQueue`의 비블로킹 삽입 메서드
    - 용량 초과 시 `false`를 반환하며 HTTP 스레드의 흐름을 막지 않음
- `take()`: 큐가 비어 있으면 새 항목이 도착할 때까지 Worker 스레드가 대기
    - 하지만 가상 스레드에서 실행되므로 대기 중 플랫폼 스레드를 점유하지 않음

### 모니터링 메트릭

`PaymentConfirmChannel`은 `@PostConstruct`에서 Micrometer `Gauge` 두 개를 등록했다.

|                    메트릭                    |            설명             |
|:--------------------------------------------:|:---------------------------:|
|     `payment_confirm_channel_queue_size`     | 현재 큐에 대기 중인 항목 수 |
| `payment_confirm_channel_remaining_capacity` |       큐의 잔여 용량        |

---

## ImmediateWorker vs OutboxWorker 역할 분담

두 Worker는 동일한 복구 사이클 (`OutboxProcessingService`)을 호출하지만, 트리거 방식과 담당 영역이 다르다.

### 비교

|    항목     |       OutboxImmediateWorker        |                 OutboxWorker                  |
|:-----------:|:----------------------------------:|:---------------------------------------------:|
|   트리거    | `channel.take()` — 채널 수신 즉시  | `@Scheduled(fixedDelay=5000ms)` — 주기적 폴링 |
|    역할     |       정상 경로의 즉시 처리        |      폴백 처리 + IN_FLIGHT 타임아웃 복구      |
|   스레드    | 가상 스레드 300개 (SmartLifecycle) |              스케줄러 스레드 1개              |
|  처리 대상  |       채널에서 꺼낸 orderId        |       DB에서 PENDING 배치 조회 (100건)        |
| 재시도 처리 |       최초 시도로 해당 없음        |       전담 — `nextRetryAt` 기준 필터링        |

### 재시도 트리거

실패한 건은 `nextRetryAt`만 기록한 채 PENDING 상태로 DB에 저장되고, 이후 OutboxWorker가 5초 간격으로 실행되어 조건에 맞는 건들을 일괄 복구한다.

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

- DB의 시각 컬럼과 Worker 폴링을 통해 재시도
- 한 결제 건 한도 도달 시간 = `(시도 시간 + 5s 백오프 + 0~5s 폴링) × 4` ≈ 약 20~40s

### FIXED 5s 선정 이유

FIXED 백오프는 재시도가 한꺼번에 몰릴 수 있으나, 당시 시스템 부하 규모에서 몰림 자체가 만들어지지 않는다 가정하여 지수 백오프 전략을 선택하지 않았다.

|         항목          |                         값                         |
|:---------------------:|:--------------------------------------------------:|
|  최종 벤치마크 부하   |             100 req/s (고지연 케이스)              |
|  PG 5xx 실패율 가정   |                         5%                         |
| retry 진입 — 5초 누적 |           100 req/s × 5% × 5s ≈ **25건**           |
|      batch-size       | **100** — 5초 누적분이 한 폴링 틱에 모두 처리 가능 |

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
    POLL --> RECOVER["Step 0: IN_FLIGHT 타임아웃 복구\n(5분 초과 -> PENDING)"]:::fallback
    RECOVER --> BATCH["Step 1: PENDING 배치 조회"]:::fallback
    BATCH --> PROCESS
    LOG -.->|" 다음 폴링 틱에서 처리 "| POLL
```

---

## 벤치마크 결과

|  네트워크 지연 환경   |   전략    |       TPS       | Confirm 응답 (med) | E2E Latency (med) |   요청 유실   |
|:---------------------:|:---------:|:---------------:|:------------------:|:-----------------:|:-------------:|
| **고지연** (2.0~3.5s) |   Sync    |      54.1       |      6,157ms       |      3,190ms      |     1,945     |
| **고지연** (2.0~3.5s) | **Async** | **79.8 (+47%)** |     **5.3ms**      |    **2,820ms**    | **0 (-100%)** |
| **저지연** (0.1~0.3s) | **Sync**  |      106.4      |       210ms        |       211ms       |       0       |
| **저지연** (0.1~0.3s) |   Async   |      93.5       |       6.3ms        |       305ms       |       0       |

- 고지연 환경에서 Async 전략이 TPS 47% 상승, 요청 유실 100% 감소를 기록
- 저지연 환경에서는 Sync가 약간 유리
    - Outbox 비동기 처리 오버헤드 (채널 offer, DB PENDING 기록)가 추가되기 때문

전체 측정 히스토리와 시행착오는 [Benchmark-Report](Benchmark-Report) 참고.

---

## 설계 결정 요약

|                            결정                             |                                   이유                                    |
|:-----------------------------------------------------------:|:-------------------------------------------------------------------------:|
|       `@Async` 제거, `LinkedBlockingQueue` 채널 도입        |      HTTP 스레드와 Worker 스레드의 물리적 분리로 DB 커넥션 고갈 해결      |
|          `offer()` 비블로킹 + `OutboxWorker` 폴백           |   HTTP 응답을 절대 지연시키지 않되, 큐 포화 시에도 누락 없이 처리 보장    |
|                 채널 capacity 제한 (5,000)                  | 무제한 큐는 메모리 압박 위험. capacity 초과 시 `false` 반환으로 배압 제어 |
|       `OutboxImmediateWorker`에 `SmartLifecycle` 적용       |           앱 시작/종료 시 Worker 스레드의 안전한 생명주기 관리            |
|                재시도는 `OutboxWorker` 전용                 |         ImmediateWorker 채널에 재push하면 `nextRetryAt` 우회 위험         |
|    가상 스레드는 Worker에만, Tomcat은 플랫폼 스레드 유지    |        VT Worker는 I/O 대기에 최적화, Tomcat VT는 DB 풀 경합 악화         |
|                 IN_FLIGHT 5분 타임아웃 복구                 |                  Worker 비정상 종료 시 데드 레코드 방지                   |
| Micrometer 큐 모니터링 (`queue_size`, `remaining_capacity`) |                    큐 포화 사전 감지, 운영 가시성 확보                    |

---

## 관련 문서

- [결제 상태 관리](state-management) — 상태 머신, `RecoveryDecision`(모놀리스 시점, 현재는 EOS 컨슈머 모델로 대체) 복구 결정 값 객체
- [재시도와 복구](retry-recovery) — `RetryPolicy` 백오프 전략, IN_FLIGHT 원자적 선점, 재고 복구 가드 (모놀리스 시점, 현재는 삭제됨)
- 블로그 포스트: [비동기 결제 처리 플로우 구현](https://hyoguoo.github.io/blog/async-payment-flow)

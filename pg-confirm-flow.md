# PG 결제 확인 처리 흐름

> pg-service 가 `payment.commands.confirm` 메시지 한 건을 받아 PG 벤더에 승인 요청을 보내고 결과를 회신하기까지 한 사이클을 다룸

---

## 핵심 설계 — PG 호출을 listener thread 에서 분리

결제 흐름은 크게 listener / Worker / 릴레이 Worker 세 단계로 분리된다.

- listener thread — `pg_inbox` 에 처리 시그널 (PENDING) INSERT + Kafka ack 까지 수행
- Worker VT (Virtual Thread, 가상 스레드) 큐에서 꺼내 PG 벤더 호출 + 결과 반영 + Outbox INSERT 진행
- 릴레이 Worker VT에서 Outbox 를 Kafka 로 발행

이전에는 listener 스레드가 벤더 호출까지 담당했으나, 벤더 지연 시간이 처리량을 저하시키는 문제를 해결하기 위해 현재 구조로 개편됐다.

---

## 한눈에 보는 흐름

```mermaid
flowchart LR
    Cmd[확인 명령<br/>payment.commands.confirm]
    L[1. listener<br/>PgInboxPendingService TX]
    Branch{inbox 상태?}
    LNew[신규<br/>PENDING INSERT + AFTER_COMMIT publishEvent]
    LActive[PENDING 또는 IN_PROGRESS<br/>INSERT 없이 채널 재적재]
    LTerm[terminal 재수신<br/>storedStatusResult 직접 재발행<br/>Worker 큐 우회]
    Inbox[(pg_inbox)]
    Ch1[2. 작업 큐<br/>인메모리 채널<br/>cap=1024]
    PollA[폴링 폴백<br/>PENDING 60s, IN_PROGRESS 60s 잔존]
    W[3. Worker VT<br/>TX_A: PENDING -> IN_PROGRESS<br/>벤더 호출<br/>TX_B: 종결 + Outbox INSERT]
    Vendor[PG 벤더]
    Outbox[(pg_outbox)]
    Ch2[4. 발행 큐<br/>인메모리 채널]
    PollB[폴링 폴백<br/>processed_at NULL]
    RW[5. 릴레이 Worker VT<br/>Kafka send]
    Confirmed[확정 이벤트<br/>payment.events.confirmed]
    Cmd --> L
    L --> Branch
    Branch -->|신규| LNew
    Branch -->|PENDING, IN_PROGRESS| LActive
    Branch -->|APPROVED, FAILED, QUARANTINED| LTerm
    LNew --> Inbox
    LNew -. AFTER_COMMIT .-> Ch1
    LActive -. 채널 재적재 .-> Ch1
    LTerm --> Outbox
    LTerm --> Confirmed
    Ch1 --> W
    PollA -. 회수 .-> W
    W --> Inbox
    W --> Vendor
    W --> Outbox
    Outbox -. AFTER_COMMIT .-> Ch2
    Ch2 --> RW
    PollB -. 회수 .-> RW
    RW --> Confirmed
```

- listener와 PG 호출 분리: Inbox INSERT 후 즉시 ack를 반환하여 벤더 지연 시간이 인바운드 처리량에 영향을 주지 않음
- 각 단계 사이에 인메모리 큐와 폴링 폴백 구성: 예외 발생 시 폴링을 통해 안전하게 복구
- DB SoT: Inbox 상태와 Outbox `processed_at` 만 보면 어디까지 처리됐는지 확인 가능

### 단계 사이에 채널을 두는 이유

단일 스레드가 두 단계를 동시에 처리하면 다음 단계의 응답 대기로 인해 스레드가 점유된다.

- listener 가 벤더 호출 시: 벤더 HTTP latency (수백 ms ~ 수 초) 동안 다음 record poll 불가
- Worker가 Kafka send 까지 하면: broker ack 대기 동안 다음 작업 take 불가

단계 사이에 인메모리 채널과 워커 (가상 스레드)를 배치하여 스레드 점유를 최소화한다.

- 채널은 fast-path 역할을 수행하여, 빠르게 작업을 수행
- 장애가 발생하더라도 RDB (`pg_inbox` / `pg_outbox`)을 보고 폴링 폴백이 자동 복구

---

## 두 도메인 테이블 — Inbox / Outbox

흐름은 두 테이블 위에서 진행된다.

### 처리 이력 (`pg_inbox`)

- 주문 ID 1개 = 1 row
- 상태는 `PENDING → IN_PROGRESS → APPROVED / FAILED / QUARANTINED`를 가짐
- amount, storedStatusResult (종결 시점 결과 페이로드), reasonCode 를 함께 보관

### 발행 대기 테이블 (`pg_outbox`)

- 발행할 메시지 1건 = 1 row
- `topic` / `key` / `payload` / `available_at` (이 시각 이후에만 발행) /`processed_at` (NULL = 미발행)
- `processed_at IS NULL AND available_at ≤ NOW()` 조건의 row 만 발행 대상

### 같은 트랜잭션에 묶이는 규칙

Worker 단계는 두 개의 짧은 트랜잭션으로 분리되며, 외부 HTTP 호출을 포함하므로 단일 트랜잭션으로 묶지 않는다.

```mermaid
flowchart LR
    subgraph TXA[TX_A - 짧게]
        A[Inbox: PENDING -> IN_PROGRESS<br/>CAS UPDATE]
    end
    subgraph H[벤더 호출]
        H1[POST /confirm<br/>blocking, VT]
    end
    subgraph TXB[TX_B - 결과 반영]
        B1[Inbox: IN_PROGRESS -> 종결<br/>+ storedStatusResult]
        B2[Outbox INSERT<br/>processed_at = NULL]
    end

    TXA --> H --> TXB --> Commit[TX_B 커밋]
    Commit --> Relay[릴레이가 Outbox 발행]
    Relay --> Mark[Outbox.processed_at = now<br/>별도 TX]
```

---

## Inbox 상태 머신

```mermaid
stateDiagram-v2
    [*] --> PENDING: listener INSERT
    PENDING --> IN_PROGRESS: Worker 선점 (TX_A CAS)
    IN_PROGRESS --> APPROVED: 벤더 승인 성공<br/>(또는 중복 승인 + 금액 일치 보정)
    IN_PROGRESS --> FAILED: 확정 실패 (재시도 불가)
    IN_PROGRESS --> QUARANTINED: 재시도 소진 / 금액 불일치 /<br/>벤더 응답 미확정
    [*] --> QUARANTINED: 보정 경로 신설<br/>(벤더만 승인 + 이력 부재 + 금액 불일치 /<br/>벤더 조회 미확정)
    APPROVED --> APPROVED: 종결 재수신 -> 결과 재발행만
    FAILED --> FAILED: 동일
    QUARANTINED --> QUARANTINED: 동일
```

- 종결 상태 불변 — APPROVED / FAILED / QUARANTINED 이후 전이 없음
- IN_PROGRESS 재수신 — 벤더 재호출 (멱등성 보장 형태로 호출)
- QUARANTINED — 운영자 검토 격리 상태 (현재 자동 복구 대상 아님)

---

## 정상 흐름 — 한 사이클

처음 들어온 명령이 한 번의 벤더 호출로 승인되고, 확정 이벤트가 정상 발행되는 흐름.

```mermaid
sequenceDiagram
    autonumber
    participant Q_in as Kafka 인바운드<br/>payment.commands.confirm
    participant L as ① listener thread
    participant Redis as Redis dedupe
    participant Inbox as pg_inbox
    participant Ch1 as ② 작업 큐<br/>(인메모리 채널)
    participant W as ③ Worker VT
    participant Vendor as PG 벤더 (HTTP)
    participant Outbox as pg_outbox
    participant Ch2 as ④ 발행 큐<br/>(인메모리 채널)
    participant RW as ⑤ 릴레이 Worker VT
    participant Q_out as Kafka 아웃바운드<br/>payment.events.confirmed
    Q_in ->> L: poll() -> record<br/>{orderId, paymentKey, amount,<br/>vendorType, eventUuid, attempt=1}

    rect rgba(180, 220, 255, 0.18)
        Note over L,Inbox: listener TX — Inbox 시그널 INSERT
        L ->> Redis: SET evt:seen:{uuid} NX EX 1h
        Redis -->> L: OK — 신규 키
        L ->> Inbox: INSERT WHERE order_id=?<br/>{order_id, amount, status=PENDING}
        Note over Inbox: COMMIT
    end

    L -->> Ch1: AFTER_COMMIT — InboxReadyEvent(inboxId)<br/>+ OTel ctx + MDC 캡처
    L -->> Q_in: offset commit & 다음 poll<br/>여기까지 listener thread 끝
    Ch1 ->> W: take() -> inboxId 수령

    rect rgba(220, 240, 200, 0.22)
        Note over W,Inbox: TX_A — 짧게 잠금 (자체 @Transactional)
        W ->> Inbox: SELECT FOR UPDATE SKIP LOCKED<br/>WHERE id=? AND status=PENDING
        Inbox -->> W: row {status=PENDING}
        W ->> Inbox: UPDATE status=IN_PROGRESS,<br/>updated_at=now
        Note over Inbox: TX_A COMMIT — 잠금 즉시 해제
    end

    W ->> Vendor: POST /confirm<br/>headers: Idempotency-Key=orderId<br/>(블로킹, but VT 라 캐리어 양보)
    Vendor -->> W: 200 OK<br/>{paymentKey, totalAmount,<br/>approvedAt, status=DONE}

    rect rgba(220, 240, 200, 0.22)
        Note over W,Outbox: TX_B — 결과 반영 (자체 @Transactional)
        W ->> Inbox: UPDATE status=APPROVED,<br/>stored_status_result=<벤더 응답 JSON><br/>WHERE id=? AND status=IN_PROGRESS
        W ->> Outbox: INSERT row<br/>{topic: payment.events.confirmed,<br/>payload: APPROVED + amount + approvedAt,<br/>processed_at: NULL}
        Note over W,Outbox: TX_B COMMIT
    end

    Outbox -->> Ch2: AFTER_COMMIT — OutboxReadyEvent(outboxId)<br/>+ OTel ctx + MDC 캡처
    Ch2 ->> RW: take() -> outboxId
    RW ->> Outbox: SELECT id (재확인)
    RW ->> Q_out: KafkaTemplate.send(record).get(10s)<br/>traceparent 자동 주입
    Q_out -->> RW: ack
    RW ->> Outbox: UPDATE processed_at = now<br/>(auto-commit)
```

### 폴백

각 단계 실패가 어떻게 회복되는지 내용은 다음과 같다.

|               실패 지점               |          결과 상태           |                                           회복 경로                                           |
|:-------------------------------------:|:----------------------------:|:---------------------------------------------------------------------------------------------:|
| listener 의 PENDING INSERT 자체 실패  |     Kafka offset 미커밋      |                                Kafka 재배달 → listener 재진입                                 |
| AFTER_COMMIT 채널 적재 실패 (큐 가득) |  Inbox PENDING 그대로 남음   |               폴링 폴백이 `WHERE status=PENDING AND received_at < now-Ns` 회수                |
|   TX_A 커밋 후 Worker / JVM 크래시    |    Inbox IN_PROGRESS 잔존    | 폴링 폴백이 `WHERE status=IN_PROGRESS AND updated_at < now-60s` 회수 후 재진입 시 벤더 재호출 |
| 벤더 호출 직후 + TX_B 시작 전 크래시  | 위와 동일 (IN_PROGRESS 잔존) |                                           위와 동일                                           |
|            TX_B 커밋 실패             |    Inbox IN_PROGRESS 잔존    |                                           위와 동일                                           |
|      Kafka send 실패 / 타임아웃       |  Outbox.processed_at = NULL  |                          폴링이 `processed_at IS NULL` 회수 → 재발행                          |

---

## 분기

### 벤더 응답 4분기

Worker의 벤더 호출 응답에 따라 TX_B 안에서 4가지 경로로 갈린다.

```mermaid
flowchart TD
    Call[벤더 승인 호출]
    Call --> R{응답 분류}
    R -->|승인 성공| Suc[Inbox: APPROVED<br/>Outbox: APPROVED INSERT]
    R -->|" 확정 실패<br/>재시도 불가 "| Fail[Inbox: FAILED<br/>Outbox: FAILED INSERT]
    R -->|" 일시 실패<br/>재시도 가능 "| Retry{잔여 시도?}
    R -->|" 중복 승인 응답<br/>ALREADY_PROCESSED "| Dup[중복 승인 보정 경로]
    Retry -->|" 잔여 있음<br/>시도 < 4 "| Sched[Outbox: 재시도 명령 INSERT<br/>available_at = now + backoff<br/>Inbox: IN_PROGRESS 유지]
    Retry -->|" 시도 소진<br/>시도 ≥ 4 "| Dlq[Outbox: 격리 큐 메시지 INSERT<br/>Inbox: IN_PROGRESS 유지]
```

재시도 정책 — 지수 백오프 + 균등 jitter ±25%. `RetryPolicy.computeBackoff` 는 실패한 시도 번호 (attempt) 를 인자로 받는다:

| 실패한 시도(attempt) | 백오프 (jitter 적용 범위) |
|:--------------------:|:-------------------------:|
|          1           |     2s (1.5s ~ 2.5s)      |
|          2           |     6s (4.5s ~ 7.5s)      |
|          3           |    18s (13.5s ~ 22.5s)    |
|       4 (소진)       |         격리 큐로         |

재시도 메시지는 외부 스케줄러 없이 Outbox `available_at` 시각으로 지연시킨다.

### 중복 승인 응답 보정

네트워크 단절 후 재시도 시 벤더 측 승인은 완료되었으나 내부 처리 이력이 없는 간극이 발생할 수 있으며, 이를 5가지 경로로 보정한다.

```mermaid
flowchart TD
    Trig[벤더가 ALREADY_PROCESSED 반환]
    Trig --> Q[벤더 상태 조회 1회]
    Q -->|" 조회 실패<br/>타임아웃/5xx/네트워크 "| I[격리 - 사유: 벤더 응답 미확정]
    Q -->|조회 성공| Exists{Inbox 존재?}
    Exists -->|있음| AmtE{Inbox 금액 == 벤더 금액?}
    AmtE -->|일치| Reemit[저장된 결과 재발행<br/>Inbox 변경 없음]
    AmtE -->|불일치| QuarE[격리 - 사유: 금액 불일치]
    Exists -->|없음| AmtA{명령 금액 == 벤더 금액?}
    AmtA -->|일치| ApprA[Inbox 행 추가 -> APPROVED<br/>+ 운영 알림]
    AmtA -->|불일치| QuarA[Inbox 행 추가 -> QUARANTINED<br/>사유: 금액 불일치]
```

### 격리 큐 (DLQ) 처리

재시도 4회로도 확정을 못 한 명령이 격리 큐로 들어가면서, 별도 컨슈머 그룹이 처리한다.

```mermaid
sequenceDiagram
    autonumber
    participant Q_dlq as Kafka<br/>payment.commands.confirm.dlq
    participant PG as DLQ 컨슈머
    participant Inbox as pg_inbox
    participant Outbox as pg_outbox
    Q_dlq ->> PG: 격리 명령
    PG ->> Inbox: SELECT FOR UPDATE WHERE order_id=?

    alt Inbox 부재
        PG -->> PG: 경고 로그, return
    else 이미 종결 상태
        PG -->> PG: 무시 (멱등 흡수)
    else non-terminal
        PG ->> Inbox: UPDATE status=QUARANTINED,<br/>reason_code='RETRY_EXHAUSTED'
        PG ->> Outbox: INSERT (events.confirmed, QUARANTINED)
        Note over PG,Outbox: 단일 트랜잭션 커밋
    end
```

격리 처리 자체가 실패해도 Kafka offset 이 커밋되지 않아 재진입 가능하고, Inbox UNIQUE 제약과 종결 상태 가드가 중복을 흡수한다.

### 종결 상태 재수신

종결 상태인 주문에 동일 명령이 인입되면 벤더를 호출하지 않고 기존 결과를 Outbox에 삽입하여 재발행한다.

---

## 결과 메시지 종류

발행되는 메시지 5가지.

|            토픽 + 본문 status            |                의미                |               발행 시점                |
|:----------------------------------------:|:----------------------------------:|:--------------------------------------:|
|  `payment.events.confirmed` (APPROVED)   | 승인 확정 — amount + 승인시각 포함 | 벤더 승인 성공 / 중복 보정 + 금액 일치 |
|   `payment.events.confirmed` (FAILED)    |       확정 실패 — 사유 코드        |             벤더 확정 실패             |
| `payment.events.confirmed` (QUARANTINED) |          격리 — 사유 코드          |     격리 큐 처리 / 중복 보정 격리      |
|   `payment.commands.confirm` (재시도)    |   같은 명령 self-loop, 지연 발행   |       일시 실패 + 잔여 시도 있음       |
|      `payment.commands.confirm.dlq`      |           시도 소진 명령           |         일시 실패 + 시도 소진          |

수신측인 payment-service 는 `payment.events.confirmed` 한 토픽만 구독하고, 본문의 `status` 로 분기한다.

---

## 관련 위키

- [Outbox 패턴](outbox-pattern) — 두 Outbox 모델 (payment / pg) 비교 + 발행 보장 메커니즘
- [Outbox 채널 디스패치](outbox-channel-dispatch) — pg-service 인메모리 채널 + OTel / MDC 핸드오프 상세
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) — at-least-once + 멱등 소비 + DLQ
- [전략 패턴 기반 멀티 PG 연동](pg-strategy) — Toss / NicePay / Fake 어댑터 분기
- [분산 트레이싱](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트

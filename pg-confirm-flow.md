# PG 결제 확인 처리 흐름

> 🚧 **Phase 6 작업 중**

> pg-service 가 `payment.commands.confirm` 메시지 한 건을 받아 PG 벤더에 승인 요청을 보내고  
> `payment.events.confirmed` (또는 재시도 / 격리 메시지) 로 결과를 회신하기까지 한 사이클을 다룬다.  
> 발행 보장 메커니즘은 [Outbox 패턴](outbox-pattern), 채널 + 워커 분리는 [채널 디스패치](outbox-channel-dispatch),  
> 메시지 멱등 소비 일반론은 [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) 를 참조한다.

---

## 핵심 설계 — PG 호출을 listener thread 에서 분리

PG 벤더 호출은 외부 HTTP 라 latency 가 가변적이고 블로킹된다. 이걸 Kafka listener thread 안에서 직접 부르면 인바운드 throughput 이 벤더 latency 에 묶인다.

이 페이지의 흐름은 그래서 **listener / 워커 / 릴레이 워커 세 단계로 분리**된다.

- **listener thread** — `pg_inbox` 에 처리 시그널 (PENDING) INSERT + Kafka ack 까지만.
- **워커 VT** — 큐에서 꺼내 PG 벤더 호출 + 결과 반영 + Outbox INSERT. 블로킹은 여기서.
- **릴레이 워커 VT** — Outbox 를 Kafka 로 발행.

각 단계 사이에는 **인메모리 큐 + 폴백 폴링** 이중 경로가 있다. 어디서 죽어도 폴백이 회수한다.

---

## 한눈에 보는 흐름

```mermaid
flowchart LR
    Cmd[확인 명령<br/>payment.commands.confirm]
    L[1. listener<br/>PgInboxPendingService TX]
    Branch{inbox 상태?}
    LNew[신규 또는 PENDING 또는 IN_PROGRESS<br/>PENDING INSERT + AFTER_COMMIT publishEvent]
    LTerm[terminal 재수신<br/>storedStatusResult 직접 재발행<br/>워커 큐 우회]
    Inbox[(pg_inbox)]
    Ch1[2. 작업 큐<br/>인메모리 채널<br/>cap=1024]
    PollA[폴백 폴링<br/>PENDING 60s, IN_PROGRESS 60s 좀비]
    W[3. 워커 VT<br/>TX_A: PENDING -> IN_PROGRESS<br/>벤더 호출<br/>TX_B: 종결 + Outbox INSERT]
    Vendor[PG 벤더]
    Outbox[(pg_outbox)]
    Ch2[4. 발행 큐<br/>인메모리 채널]
    PollB[폴백 폴링<br/>processed_at NULL]
    RW[5. 릴레이 워커 VT<br/>Kafka send]
    Confirmed[확정 이벤트<br/>payment.events.confirmed]
    Cmd --> L
    L --> Branch
    Branch -->|신규, PENDING, IN_PROGRESS| LNew
    Branch -->|APPROVED, FAILED, QUARANTINED| LTerm
    LNew --> Inbox
    LNew -. AFTER_COMMIT .-> Ch1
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

세 가지 원칙으로 정리된다.

- **listener 가 PG 호출에 묶이지 않는다** — Inbox 시그널 INSERT + ack 가 끝. 벤더 latency 가 인바운드 처리량에 영향 없음.
- **두 단계마다 인메모리 큐 + 폴백 폴링** — 채널 적재 실패 / 워커 크래시 / 발행 실패, 어느 단계에서 죽어도 폴링이 줍는다.
- **DB 가 단일 진실원** — Inbox 상태와 Outbox `processed_at` 만 보면 어디까지 처리됐는지 알 수 있다.

### 단계 사이에 채널을 두는 이유

한 스레드가 두 단계를 같이 수행하면 다음 단계의 ack / 응답 대기에 묶인다.

- **listener 가 벤더 호출까지 하면** — 벤더 HTTP latency (수백 ms ~ 수 초) 동안 다음 record poll 불가. `max.poll.interval.ms` 초과 시 파티션 리밸런스.
- **워커가 Kafka send 까지 하면** — broker ack 대기 동안 다음 작업 take 불가. 큐 적체.

각 단계 사이에 인메모리 채널 + 별도 워커 VT 를 끼워 스레드를 즉시 풀어 준다.
채널은 fast-path 고, RDB (`pg_inbox` / `pg_outbox`) 가 SoT 라 채널 휘발 / 워커 크래시 시 폴백 폴링이 자동 회수한다.

---

## 두 도메인 테이블 — Inbox / Outbox

흐름은 두 테이블 위에서 진행된다.

**처리 이력 (`pg_inbox`)** — 한 결제가 어디까지 처리됐는지에 대한 단일 진실원이자 워커의 작업 큐 겸용. 주문 ID 1개 = 1 row (`order_id` UNIQUE).
상태는`PENDING → IN_PROGRESS → APPROVED / FAILED / QUARANTINED` 이며,
amount, storedStatusResult (종결 시점 결과 페이로드), reasonCode 를 함께 보관한다.

**발행 큐 (`pg_outbox`)** — 발행할 메시지 1건 = 1 row. `topic` / `key` / `payload` / `available_at` (이 시각 이후에만 발행) /
`processed_at` (NULL = 미발행). `processed_at IS NULL AND available_at ≤ NOW()` 조건의 row 만 발행 대상이다.

### 같은 트랜잭션에 묶이는 규칙

워커 단계는 짧은 TX 두 개로 나뉜다 — 가운데 벤더 HTTP 호출이 끼므로 한 TX 로 묶지 않는다.

```mermaid
flowchart LR
    subgraph TXA[TX_A - 짧게]
        A[Inbox: PENDING -> IN_PROGRESS<br/>CAS UPDATE]
    end
    subgraph H[벤더 호출<br/>DB 자유]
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

- TX_A 는 잠금만 짧게 잡고 즉시 커밋한다 — 벤더 호출 동안 DB 커넥션 점유 안 함.
- 벤더 호출은 가상 스레드 안에서 블로킹. DB 자유 상태.
- TX_B 안에서 Inbox 종결 전이와 Outbox INSERT 가 같은 TX 로 묶인다 — 한쪽만 성공하면 결과 상태와 발행 메시지가 어긋난다.
- 발행 (Kafka send + processed_at 갱신) 은 또 별도 트랜잭션이다.

---

## Inbox 상태 머신

```mermaid
stateDiagram-v2
    [*] --> PENDING: listener INSERT
    PENDING --> IN_PROGRESS: 워커 선점 (TX_A CAS)
    IN_PROGRESS --> APPROVED: 벤더 승인 성공<br/>(또는 중복 승인 + 금액 일치 보정)
    IN_PROGRESS --> FAILED: 확정 실패 (재시도 불가)
    IN_PROGRESS --> QUARANTINED: 재시도 소진 / 금액 불일치 /<br/>벤더 응답 미확정
    PENDING --> QUARANTINED: 벤더만 승인 + 이력 부재 + 금액 불일치 /<br/>벤더 조회 미확정
    APPROVED --> APPROVED: 종결 재수신 → 결과 재발행만
    FAILED --> FAILED: 동일
    QUARANTINED --> QUARANTINED: 동일
```

- 종결 상태 (APPROVED / FAILED / QUARANTINED) 는 변하지 않는다.
- IN_PROGRESS 에서 같은 명령이 또 들어오면 벤더를 다시 호출한다. (멱등성 보장 형태로 호출)
- QUARANTINED 는 현재 자동 복구 대상이 아니라 운영자가 검토하는 격리 상태다.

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
    participant W as ③ 워커 VT
    participant Vendor as PG 벤더 (HTTP)
    participant Outbox as pg_outbox
    participant Ch2 as ④ 발행 큐<br/>(인메모리 채널)
    participant RW as ⑤ 릴레이 워커 VT
    participant Q_out as Kafka 아웃바운드<br/>payment.events.confirmed
    Q_in ->> L: poll() → record<br/>{orderId, paymentKey, amount,<br/>vendorType, eventUuid, attempt=1}

    rect rgba(180, 220, 255, 0.18)
        Note over L,Inbox: listener TX — Inbox 시그널 INSERT
        L ->> Redis: SET evt:seen:{uuid} NX EX 1h
        Redis -->> L: OK — 신규 키
        L ->> Inbox: INSERT WHERE order_id=?<br/>{order_id, amount, status=PENDING}
        Note over Inbox: COMMIT
    end

    L -->> Ch1: AFTER_COMMIT — InboxReadyEvent(inboxId)<br/>+ OTel ctx + MDC 캡처
    L -->> Q_in: offset commit & 다음 poll<br/>여기까지 listener thread 끝
    Ch1 ->> W: take() → inboxId 수령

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
    Ch2 ->> RW: take() → outboxId
    RW ->> Outbox: SELECT id (재확인)
    RW ->> Q_out: KafkaTemplate.send(record).get(10s)<br/>traceparent 자동 주입
    Q_out -->> RW: ack
    RW ->> Outbox: UPDATE processed_at = now<br/>(auto-commit)
```

### 단계별 정리

1. **listener — Inbox 시그널 INSERT + ack** (단일 TX) — Redis dedupe 통과 → inbox 상태에 따라 3분기:
   - **신규 / PENDING / IN_PROGRESS** — `PgInboxPendingService.insertPendingAndPublish` (`@Transactional(REQUIRED, timeout=5)`) 안에서 `INSERT pg_inbox status=PENDING` + 같은 TX 위에서 `PgInboxReadyEvent` publishEvent → AFTER_COMMIT 단계에서 `InboxReadyEventHandler` 가 `PgInboxChannel.offerNow` → 채널 적재 → Kafka offset commit. **벤더는 안 부른다.**
   - **terminal 재수신 (APPROVED / FAILED / QUARANTINED)** — `PgConfirmService.handleTerminal` 가 `storedStatusResult` 를 그대로 `pg_outbox` 에 INSERT 해 재발행. 벤더 호출 없음, 워커 큐 우회 → latency 우위.
   - **폴링 traceparent** — `PgInboxPollingWorker` 의 `@Scheduled` 진입은 OTel **새 root span** 으로 시작 (원 Kafka message traceparent 와의 연결은 PHASE2 로 명시 deferred — `outbox-channel-dispatch.md` 발행 측 폴링 워커와 동일 정책).
   - **보정 경로 PENDING 우회** — `DuplicateApprovalHandler` 의 inbox 신설은 PENDING 을 거치지 않고 **직접 APPROVED / QUARANTINED / IN_PROGRESS** 로 진입. 보정 경로가 이미 벤더 호출 1회를 끝낸 상태에서 PENDING 으로 돌리면 워커가 다시 벤더 호출 → ALREADY_PROCESSED → 같은 보정 경로 무한 루프 가능. PENDING 진입은 **listener 신규 분기 전용**.
   - 이후 채널 적재 → 워커 take. listener thread 의 동기 작업은 여기까지.
2. **작업 큐 (인메모리 채널)** — AFTER_COMMIT 리스너가 inboxId 를 cap=1024 채널에 논블로킹 offer. OTel + MDC snapshot 도 동봉. 큐 가득 차면 폴백 폴링이
   fallback.
3. **워커 VT — TX_A → 벤더 → TX_B** — 가상 스레드 워커가 채널에서 inboxId 를 꺼내 다음을 진행한다.
    - **TX_A** — `SELECT FOR UPDATE SKIP LOCKED WHERE status=PENDING` 으로 잠금 → `UPDATE status=IN_PROGRESS` → 즉시 커밋 (lock
      해제). 빈 결과면 다른 워커 선점 / 이미 처리된 row 라 return.
    - **벤더 HTTP** — `POST /confirm` (헤더 `Idempotency-Key: orderId`). 블로킹이지만 VT 라 캐리어 스레드는 다른 작업으로 넘어간다. DB 커넥션은 자유.
    - **TX_B** — 같은 트랜잭션 안에서 Inbox UPDATE (APPROVED + storedStatusResult) + Outbox INSERT (events.confirmed) +
      AFTER_COMMIT publishEvent. 커밋.
4. **발행 큐 (인메모리 채널)** — TX_B AFTER_COMMIT 리스너가 outboxId 를 Outbox 채널에 적재. 폴백 폴링은 `processed_at IS NULL` row 회수.
5. **릴레이 워커 VT — Kafka 발행** — 채널에서 outboxId 를 받아 Outbox row 재확인 → `KafkaTemplate.send(record).get(10s)` 동기 발행 → ack 받으면
   `UPDATE processed_at = now` (별도 TX). 이후 같은 row 는 즉시 / 폴링 양쪽에서 무시된다.

발행 단계의 채널 + 워커 메커니즘은 [채널 디스패치](outbox-channel-dispatch) 위키에서 깊게 다룬다.

### 폴백 — 어디서 죽어도 회복

각 단계 실패가 어떻게 회복되는지 내용은 다음과 같다.

|              실패 지점              |           결과 상태            | 회복 경로                                                                                                                                                                |
|:-------------------------------:|:--------------------------:|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| listener 의 PENDING INSERT 자체 실패 |      Kafka offset 미커밋      | Kafka 재배달 → listener 재진입                                                                                                                                             |
|  AFTER_COMMIT 채널 적재 실패 (큐 가득)   |    Inbox PENDING 그대로 남음    | 폴백 폴링이 `WHERE status=PENDING AND received_at < now-Ns` 회수                                                                                                            |
|     TX_A 커밋 후 워커 / JVM 크래시      |    Inbox IN_PROGRESS 좀비    | 폴백 폴링이 `WHERE status=IN_PROGRESS AND updated_at < now-60s` 회수. 재진입 시 벤더 재호출 → idempotency-key + `ALREADY_PROCESSED` 응답 → [중복 승인 보정](#중복-승인-응답-보정--already_processed) |
|    벤더 호출 직후 + TX_B 시작 전 크래시     |   위와 동일 (IN_PROGRESS 좀비)   | 위와 동일                                                                                                                                                                |
|           TX_B 커밋 실패            |    Inbox IN_PROGRESS 좀비    | 위와 동일                                                                                                                                                                |
|      Kafka send 실패 / 타임아웃       | Outbox.processed_at = NULL | 폴링이 `processed_at IS NULL` 회수 → 재발행                                                                                                                                  |

좀비 회수 임계는 벤더 호출 timeout × 2 정도가 안전하다 (예: 벤더 timeout 30s 면 60s). 너무 짧으면 정상 처리 중인 작업도 중복 진입.

---

## 분기

### 벤더 응답 4분기

워커의 벤더 호출 응답에 따라 TX_B 안에서 4가지 경로로 갈린다.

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

재시도 정책 — 지수 백오프 + 균등 jitter ±25%:

| 다음 시도 번호 | 기준 대기 시간 | jitter 적용 범위  |
|:--------:|:--------:|:-------------:|
|    2     |    2s    |  1.5s ~ 2.5s  |
|    3     |    6s    |  4.5s ~ 7.5s  |
|    4     |   18s    | 13.5s ~ 22.5s |
|  5 (소진)  |    —     |     격리 큐로     |

재시도 메시지는 외부 스케줄러 없이 Outbox `available_at` 시각으로 지연된다. 재시도 / DLQ 분기에서 Inbox 가 IN_PROGRESS 그대로 유지되는 이유는, 결과가 아직 확정되지 않았기
때문이다 — 종결 상태로의 전이는 다음 사이클에서 결정된다.

### 중복 승인 응답 보정 — `ALREADY_PROCESSED`

네트워크 단절 후 재시도, 또는 좀비 회수 시 워커가 재진입하는 경우. 벤더 측은 승인이 끝났는데 이쪽 처리 이력이 비어있을 수 있다 — 이 간극을 5경로로 보정한다.

```mermaid
flowchart TD
    Trig[벤더가 ALREADY_PROCESSED 반환]
    Trig --> Q[벤더 상태 조회 1회]
    Q -->|" 조회 실패<br/>타임아웃·5xx·네트워크 "| I[격리 - 사유: 벤더 응답 미확정]
    Q -->|조회 성공| Exists{Inbox 존재?}
    Exists -->|있음| AmtE{Inbox 금액 == 벤더 금액?}
    AmtE -->|일치| Reemit[저장된 결과 재발행<br/>Inbox 변경 없음]
    AmtE -->|불일치| QuarE[격리 - 사유: 금액 불일치]
    Exists -->|없음| AmtA{명령 금액 == 벤더 금액?}
    AmtA -->|일치| ApprA[Inbox 신설 -> APPROVED<br/>+ 운영 알림]
    AmtA -->|불일치| QuarA[Inbox 신설 -> QUARANTINED<br/>사유: 금액 불일치]
```

벤더 호출은 보정 경로 안에서도 단 1회만 일어난다. 중복 승인 응답 자체가 이미 멱등 보장의 끝단인데, 보정 단계에서 또 재시도를 돌리면 무한 루프 가능성이 생긴다. 조회 실패는 즉시 격리로 떨어뜨려 그 위험을
차단한다. 금액 불일치도 자동 승인하지 않고 격리로 — 운영자 검토 대상.

### 격리 큐 (DLQ) 처리

재시도 4회로도 확정을 못 한 명령이 격리 큐로 들어간다. 별도 컨슈머 그룹이 처리한다.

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

이미 APPROVED / FAILED / QUARANTINED 인 주문에 같은 명령이 다시 들어오면 벤더는 호출하지 않는다. Inbox 의 `storedStatusResult` 를 그대로 Outbox 에 다시
INSERT 해 같은 결과 메시지가 다시 발행된다 — 수신측이 `eventUuid` 로 멱등 흡수.

---

## 결과 메시지 종류

발행되는 메시지 5가지.

|              토픽 + 본문 status              |            의미            |                  발행 시점                  |
|:----------------------------------------:|:------------------------:|:---------------------------------------:|
|  `payment.events.confirmed` (APPROVED)   | 승인 확정 — amount + 승인시각 포함 | 벤더 승인 성공 / 중복 보정 + 금액 일치 / FCG APPROVED |
|   `payment.events.confirmed` (FAILED)    |      확정 실패 — 사유 코드       |          벤더 확정 실패 / FCG FAILED          |
| `payment.events.confirmed` (QUARANTINED) |        격리 — 사유 코드        |      격리 큐 처리 / 중복 보정 격리 / FCG 미확정       |
|     `payment.commands.confirm` (재시도)     |  같은 명령 self-loop, 지연 발행  |            일시 실패 + 잔여 시도 있음             |
|      `payment.commands.confirm.dlq`      |         시도 소진 명령         |              일시 실패 + 시도 소진              |

수신측인 payment-service 는 `payment.events.confirmed` 한 토픽만 구독하고, 본문의 `status` 로 분기한다.

---

## 향후 확장 — 최종 확정 게이트

현재는 재시도 소진 시 곧바로 격리 큐로 가지만, 후속 단계에서 그 사이에 단 한 번의 벤더 상태 조회를 끼워 분기를 추가하기로 검토 중이다.

```mermaid
flowchart LR
    Last[마지막 시도 실패] --> FCG[벤더 상태 조회 1회<br/>재시도 래핑 금지]
    FCG -->|벤더가 승인 상태| Approved[APPROVED 확정 발행]
    FCG -->|벤더가 확정 실패 상태| Failed[FAILED 확정 발행]
    FCG -->|미확정 / 모호| Quar[격리 - 사유: 미확정]
```

호출 가능 횟수가 1회로 고정되어 있어 벤더 부하가 늘지 않는다. 정말로 격리되어야 할 케이스만 격리로 보내는 것이 의도다.

---

## 관련 위키

- [Outbox 패턴](outbox-pattern) — 두 Outbox 모델 (payment / pg) 비교 + 발행 보장 메커니즘
- [Outbox 채널 디스패치](outbox-channel-dispatch) — pg-service 인메모리 채널 + OTel / MDC 핸드오프 상세
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) — at-least-once + 멱등 소비 + DLQ
- [전략 패턴 기반 멀티 PG 연동](pg-strategy) — Toss / NicePay / Fake 어댑터 분기
- [분산 트레이싱](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트

# Transactional Outbox 패턴

> 발행 의도를 RDB의 outbox row에 기록하고 Worker가 발행을 보장하는 패턴

---

## outbox 패턴 사용 이유

한 트랜잭션에서 RDB와 Kafka를 동시에 변경할 때 발생하는 위험을 dual-write 문제라 한다.

```mermaid
sequenceDiagram
    participant App as Application
    participant DB as RDB
    participant K as Kafka
    App ->> DB: BEGIN
    App ->> DB: UPDATE payment_event SET status=IN_PROGRESS
    App ->> DB: COMMIT
    Note over App,K: 이 사이에 프로세스 죽으면?
    App ->> K: send(commands.confirm)
```

순서를 어떻게 하더라도 한쪽이 성공하고 다른 쪽이 실패하는 경우 문제가 발생한다.

- DB 커밋 → Kafka 발행: 발행 직전 프로세스 죽으면 결제는 IN_PROGRESS 인데 PG 호출이 영원히 시작되지 않음
- Kafka 발행 → DB 커밋: 발행은 됐는데 DB 가 롤백되면 PG 가 confirm 했지만 이쪽은 결제를 시작도 안 한 상태

본 프로젝트는 이를 해결하기 위해, RDB에만 트랜잭션을 적용하고, 발행 의도를 같은 DB의 outbox 레코드로 기록했다.

```mermaid
sequenceDiagram
    participant App as Application
    participant DB as RDB
    participant Worker as outbox Worker
    participant K as Kafka
    App ->> DB: BEGIN
    App ->> DB: UPDATE payment_event SET status=IN_PROGRESS
    App ->> DB: INSERT payment_outbox status=PENDING
    App ->> DB: COMMIT (원자)
    Worker ->> DB: SELECT payment_outbox WHERE PENDING
    Worker ->> K: send(commands.confirm)
    Worker ->> DB: UPDATE payment_outbox SET status=DONE
```

도메인 변경과 발행 의도가 한 트랜잭션 안에서 함께 커밋되거나 함께 롤백한뒤, 그 후 별도 Worker가 PENDING 행을 픽업해 Kafka 에 발행한다.

---

## 두 모델 — 도메인 요구별 모델 정밀도

이 프로젝트에는 outbox 가 두 개 있다.

|       모델       |      위치       |                                발행 토픽                                |                             특징                             |
|:----------------:|:---------------:|:-----------------------------------------------------------------------:|:------------------------------------------------------------:|
| `payment_outbox` | payment-service |                       `payment.commands.confirm`                        | 4상태 머신 (PENDING / IN_FLIGHT / DONE / FAILED) + 선점 방식 |
|   `pg_outbox`    |   pg-service    | `payment.commands.confirm` (self-loop) / `payment.events.confirmed` ... |         processedAt + availableAt + self-loop retry          |

각 모델의 자세한 메커니즘은 아래 전용 섹션에서 다루며, 마지막 [두 모델 비교 — 메커니즘 요약](#두-모델-비교--메커니즘-한눈에) 표에서 한눈에 비교한다.

---

## payment_outbox — 4상태 머신

상태를 세분화한 모델로, 다중 인스턴스의 중복 처리를 막기 위해 픽업 전 선점 단계를 거친다.

```mermaid
stateDiagram-v2
    [*] --> PENDING: confirm TX 내 INSERT
    PENDING --> IN_FLIGHT: claimToInFlight
    IN_FLIGHT --> DONE: Kafka 발행 성공
    IN_FLIGHT --> FAILED: 보상 경로 진입 (현재 도달 코드 경로 없음)
    IN_FLIGHT --> PENDING: in-flight 타임아웃 초과 (retryCount+1, nextRetryAt 갱신)
    DONE --> [*]
    FAILED --> [*]
```

|   상태    |                                          의미                                          |
|:---------:|:--------------------------------------------------------------------------------------:|
|  PENDING  |                             발행 대기. Worker가 픽업 가능                              |
| IN_FLIGHT |                             한 Worker가 선점, 발행 진행 중                             |
|   DONE    |                              Kafka 발행 성공 (종결 상태)                               |
|  FAILED   | 보상 경로에서 영구 실패로 마킹하는 종결 상태 (dead-terminal, 현재 도달 코드 경로 없음) |

### 핵심 동작

- `PENDING → IN_FLIGHT` 선점은 원자 UPDATE
- 발행 결과를 확인한 뒤 DONE 으로 전이
    - 확인 없이 DONE 을 찍으면 발행 실패를 놓치므로, 호출 스레드가 결과를 기다리는 동기 발행을 택함
    - 대기는 가상 스레드에서 일어나 캐리어 스레드를 잡지 않아, 대기 비용을 감수할 수 있음
- 발행 실패 시 예외로 인해 트랜잭션이 롤백되어 PENDING 상태로 복귀
    - outbox의 핵심은 발행 의도 보존이므로, 별도 상태 관리 없이 롤백을 통해 실패를 복구
    - OutboxWorker (5초 주기)가 PENDING 을 다시 픽업해 재발행

### 발행 흐름

```mermaid
flowchart LR
    Insert[confirm TX 내 payment_outbox INSERT status=PENDING]
    Insert --> Worker[OutboxWorker / AFTER_COMMIT claim -> IN_FLIGHT]
    Worker --> Pub[Kafka 발행 후 결과 대기]
    Pub -->|결과 확인 후 상태 변경| Done[toDone: status=DONE]
    Pub -->|실패| Rollback[TX 롤백 -> PENDING, 다음 cycle 재시도]
    Worker -.->|worker 죽음| Stuck[IN_FLIGHT 타임아웃 초과]
    Stuck --> Recover[타임아웃 회수: 백오프 적용 후 PENDING]
    Recover --> Worker
```

---

## pg_outbox — processedAt + availableAt 모델

pg-service의 outbox는 self-loop retry를 활용한 지연 발행이 핵심이며, 예약 시간을 컬럼에 기록한다.

### 컬럼 구성

|     컬럼      |                                의미                                |
|:-------------:|:------------------------------------------------------------------:|
| `processedAt` |         발행 성공 시각. null = 미처리 (단순 binary state)          |
| `availableAt` | 다음 발행 가능 시각 (Worker는 `availableAt <= now` 인 row 만 픽업) |
|   `attempt`   |                             시도 횟수                              |
|    `topic`    |     발행할 Kafka 토픽 이름. 한 row 가 어느 토픽으로 갈지 결정      |

### 발행 흐름 — 전체 사이클

```mermaid
flowchart TD
    K1[결제 명령 토픽 수신]
    K1 --> Consume[중복 검사 + PG 처리 진입 마킹]
    Consume --> Vendor[PG 벤더 호출]
    Vendor --> Result{결과}
    Result -->|성공 / 확정 실패| InsertResult[outbox 적재<br/>결제 결과 토픽]
    Result -->|retryable, attempt < 한도| InsertRetry[재시도 명령 적재<br/>잠시 후 같은 결제를 다시 PG 호출하기로 예약]
    Result -->|retryable, attempt ≥ 한도| InsertDlq[outbox 적재<br/>결제 명령 DLQ 토픽]
    InsertResult --> PubResult[Kafka 결제 결과 발행]
    InsertRetry --> PubRetry[예약 시각 지난 후 발행<br/>같은 결제를 자기 자신에게 다시 명령]
    InsertDlq --> PubDlq[Kafka DLQ 발행]
    PubRetry -.->|self - loop| K1
```

self-loop retry 는 같은 row 의 발행 시각 갱신이 아니라 새 row 적재 후 다시 소비하게 된다.

---

## claimToInFlight — 다중 Worker 선점 방지

조건을 만족할 때만 갱신하는 원자적 UPDATE로, 다중 인스턴스 환경에서 단일 워커만 IN_FLIGHT로 상태를 변경할 수 있다.

```sql
UPDATE payment_outbox
SET status       = 'IN_FLIGHT',
    in_flight_at = NOW()
WHERE order_id = ?
  AND status = 'PENDING'
  AND (next_retry_at IS NULL OR next_retry_at <= NOW())
```

호출 측은 갱신된 레코드 수로 선점 성공 여부를 확인한다.

- updated = 1 → 선점 성공, 발행 진행
- updated = 0 → 다른 Worker가 이미 처리 중이거나 retry 시각 미도달, 즉시 return

---

## In-flight 타임아웃 회수

Worker가 IN_FLIGHT 선점 직후 종료되면, 해당 레코드는 영구히 IN_FLIGHT 상태로 남아 다른 워커가 처리할 수 없지만, `OutboxWorker` 의 첫 단계가 이 회수를 담당한다.

```sql
UPDATE payment_outbox
SET status = 'PENDING'
WHERE status = 'IN_FLIGHT'
  AND in_flight_at < NOW() - INTERVAL N SECOND
```

---

## 관련 위키

발행 후 소비 측 멱등 / 분산 트레이스 전파는 별도 문서를 참조한다.

- [`outbox-channel-dispatch`](outbox-channel-dispatch) — 패턴 B 상세 (pg-service 의 in-memory channel + OTel/MDC 명시적 핸드오프)
- [`message-delivery-and-dedupe`](message-delivery-and-dedupe) — at-least-once 보장 + 소비자 측 멱등성 + DLQ
- [`trace-propagation`](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파
- [`event-driven-choreography`](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스

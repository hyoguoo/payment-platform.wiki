# Transactional Outbox 패턴

> RDB 변경과 Kafka 메시지 발행을 같은 트랜잭션으로 묶어야 한다.  
> 둘을 한 분산 트랜잭션에 묶지 않고, 발행 의도를 같은 RDB 의 outbox row 로 적어두고 Worker가 발행을 보장하는 패턴을 사용한다.  
> 본 프로젝트의 세 outbox 모델(payment / pg / stock) 과 발행 메커니즘을 다룬다.

---

## 표기 규칙

## 왜 outbox 인가 — Dual-write 문제

한 트랜잭션 안에서 RDB 와 Kafka 를 동시에 변경할 때 발생하는 위험을 dual-write 문제라고 부른다.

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

순서를 어떻게 짜도 한쪽이 성공하고 다른 쪽이 실패할 창이 열린다.

- DB 커밋 → Kafka 발행: 발행 직전 프로세스 죽으면 결제는 IN_PROGRESS 인데 PG 호출이 영원히 시작되지 않음
- Kafka 발행 → DB 커밋: 발행은 됐는데 DB 가 롤백되면 PG 가 confirm 했지만 이쪽은 결제를 시작도 안 한 상태

두 자원에 분산 트랜잭션(2PC — Two-Phase Commit, 두 자원이 서로 합의해야 커밋되므로 한쪽만 느려도 전체가 막힘)을 거는 것은 운영 비용이 크고 broker 가 지원하지 않는다.
이 프로젝트는 한 자원(RDB)에만 트랜잭션을 걸고, 발행 의도를 같은 RDB 에 outbox row 로 적어두는 방식을 택한다.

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

도메인 변경과 발행 의도가 한 트랜잭션 안에서 함께 커밋되거나 함께 롤백된다.
그 후 별도 Worker가 PENDING 행을 픽업해 Kafka 에 발행한다.

---

## 세 모델 — 도메인 요구별 모델 정밀도

이 프로젝트에는 outbox 가 세 개 있다.

|        모델        |       위치        |                                                발행 토픽                                                 |                          특징                          |
|:----------------:|:---------------:|:----------------------------------------------------------------------------------------------------:|:----------------------------------------------------:|
| `payment_outbox` | payment-service |                                      `payment.commands.confirm`                                      | 4상태 머신 (PENDING / IN_FLIGHT / DONE / FAILED) + 선점 방식 |
|   `pg_outbox`    |   pg-service    | `payment.commands.confirm` (self-loop) / `payment.events.confirmed` / `payment.commands.confirm.dlq` |     processedAt + availableAt + self-loop retry      |
|  `stock_outbox`  | payment-service |                                   `payment.events.stock-committed`                                   |                 pg_outbox 컬럼 + 단순 사용                 |

각 모델의 자세한 메커니즘은 아래 전용 섹션에서 다루며, 마지막 [세 모델 비교 — 메커니즘 요약](#세-모델-비교--메커니즘-한눈에) 표에서 한눈에 비교한다.

---

## payment_outbox — 4상태 머신

가장 정밀한 모델이다.
다중 인스턴스 환경에서 같은 outbox row 를 두 Worker가 동시에 픽업하지 않도록 선점 방식을 사용한다.

```mermaid
stateDiagram-v2
    [*] --> PENDING: confirm TX 내 INSERT
    PENDING --> IN_FLIGHT: claimToInFlight
    IN_FLIGHT --> DONE: Kafka 발행 성공
    IN_FLIGHT --> FAILED: 보상 경로 진입
    IN_FLIGHT --> PENDING: in-flight 타임아웃 초과
    PENDING --> PENDING: retry 카운트 증가
    DONE --> [*]
    FAILED --> [*]
```

|    상태     |            의미             |
|:---------:|:-------------------------:|
|  PENDING  |   발행 대기. Worker가 픽업 가능    |
| IN_FLIGHT |   한 Worker가 선점, 발행 진행 중   |
|   DONE    |    Kafka 발행 성공 (종결 상태)    |
|  FAILED   | 보상 경로에서 영구 실패로 마킹 (종결 상태) |

### 핵심 동작

- `PENDING → IN_FLIGHT` 는 atomic UPDATE 로 단 한 Worker만 선점 보장
- 발행이 실패하면 IN_FLIGHT 가 유지되고, 일정 시간 후 타임아웃 복구가 retry 카운트 +1 과 다음 재시도 시각 재설정과 함께 PENDING 복귀
- retry 한도를 넘으면 FAILED 로 종결

---

## pg_outbox — processedAt + availableAt 모델

pg-service 의 outbox 는 self-loop retry 의 시간 지연 발행이 핵심으로, N초 뒤에 발행하라를 RDB 컬럼 한 줄로 표현한다.

### 컬럼 구성

|      컬럼       |                          의미                          |
|:-------------:|:----------------------------------------------------:|
| `processedAt` |        발행 성공 시각. null = 미처리 (단순 binary state)        |
| `availableAt` | 다음 발행 가능 시각. Worker는 `availableAt <= now` 인 row 만 픽업 |
|   `attempt`   |             시도 횟수. retry 헤더와 함께 메시지에 동행              |
|    `topic`    |        발행할 Kafka 토픽 이름. 한 row 가 어느 토픽으로 갈지 결정        |

`payment_outbox` 와 달리 4상태 enum 을 두지 않고, self-loop retry 가 시간 축에서 일어나므로 IN_FLIGHT 같은 중간 상태가 필요 없다.

### 책임지는 토픽

같은 `pg_outbox` 테이블이 세 토픽 발행을 모두 책임진다.

- `payment.commands.confirm` — self-loop retry
- `payment.events.confirmed` — PG 결과 회신
- `payment.commands.confirm.dlq` — 재시도 한도 초과 격리

### 발행 흐름

```mermaid
flowchart LR
    Insert[confirm TX 내 pg_outbox INSERT availableAt=now]
    Insert --> Worker[PgOutboxImmediateWorker availableAt <= now 픽업]
    Worker --> Pub[Kafka 발행]
    Pub -->|성공| Mark[processedAt = now]
    Pub -->|retryable 실패| Reschedule[availableAt = now + backoff attempt+1]
    Reschedule --> Worker
```

---

## stock_outbox — pg_outbox 동격 구조 + 단순 사용

재고 확정 통지(`payment.events.stock-committed`) 는 단방향 사실 전파다.
테이블 구조는 `pg_outbox` 와 같지만, retry 부담이 없어 `processedAt` 한 컬럼만 의미를 갖는다.

### 발행 entry point — 두 개

|            Entry point             |                            트리거                            |                역할                |
|:----------------------------------:|:---------------------------------------------------------:|:--------------------------------:|
| `StockOutboxImmediateEventHandler` | `@TransactionalEventListener(AFTER_COMMIT)` + `@Async` VT |      정상 경로 — 트랜잭션 커밋 직후 발행       |
|        `StockOutboxWorker`         |                   `@Scheduled` (기본 5초)                    | 폴링 폴백 — 즉시 경로 실패 / Worker 크래시 회복 |

두 entry point 모두 `relay(outboxId)` 단일 키로 진입한다.
`processedAt != null` 체크 한 줄이 중복 진입의 멱등성을 보장하므로 `payment_outbox` 같은 4상태 머신이 필요 없다.

### 발행 흐름

```mermaid
flowchart LR
    Pay[handleApproved TX 내 stock_outbox INSERT]
    Pay --> Listen[StockOutboxImmediateEventHandler AFTER_COMMIT]
    Listen --> Relay[StockOutboxRelayService.relay]
    Relay --> Check{processedAt != null}
    Check -->|이미 처리됨| Skip[no-op]
    Check -->|미처리| Pub[Kafka 발행]
    Pub --> Mark[markProcessed now]
```

---

## 즉시 발행 + 폴링 폴백 — 두 entry point 패턴

세 outbox 모두 두 가지 발행 entry point 를 갖지만, 즉시 경로의 메커니즘은 두 갈래로 갈린다.

### 패턴 A — AFTER_COMMIT 리스너 (payment_outbox / stock_outbox)

```mermaid
flowchart LR
    TX[트랜잭션 커밋] -->|즉시 경로| Listen[TransactionalEventListener AFTER_COMMIT + Async VT]
    Listen --> Relay[OutboxRelayService.relay]
    Sched[Scheduled OutboxWorker] -->|폴백 경로| Relay
```

`@TransactionalEventListener(AFTER_COMMIT)` 가 트랜잭션 정상 커밋 직후에만 호출되는 Spring 이벤트 리스너 어노테이션이다.
`@Async` 는 호출을 별도 스레드 풀에서 실행하는 어노테이션으로, 본 프로젝트는 가상 스레드 풀(VT)을 사용한다.
같은 `OutboxRelayService.relay` 메서드를 두 entry point 가 공유한다.

### 패턴 B — In-memory channel (pg_outbox)

pg-service 의 outbox 발행은 Kafka consumer 스레드 안에서 트리거된다.
consumer 스레드가 `KafkaTemplate.send().get(timeout)` 으로 broker ack 까지 직접 기다리면 같은 스레드의 다음 `poll()` 이 그 시간만큼 묶여 lag 이 쌓이므로,
consumer 는 `OutboxJob` 을 in-memory `LinkedBlockingQueue` 에 offer 만 하고,
별도 VT Worker(`PgOutboxImmediateWorker` ×`worker-count`)가 take 해 발행한다.

```mermaid
flowchart LR
    Consumer[Kafka consumer 스레드<br/>OTel context 캡처] -->|offer| Channel[PgOutboxChannel<br/>LinkedBlockingQueue]
    Channel -->|take| Worker[PgOutboxImmediateWorker<br/>VT consumer loop]
    Worker --> Relay[PgOutboxRelayService.relay]
    Sched[Scheduled PgOutboxPollingWorker] -->|폴백 경로| Relay
```

`OutboxJob` 안에 OTel Context / MDC ContextSnapshot 을 함께 담아 Worker 스레드에서 복원하여 로그 연속성을 유지한다.
큐가 가득 차면 폴링 폴백(`PgOutboxPollingWorker`)이 RDB 에서 직접 픽업하므로 메시지 손실은 없다.

위임 동기, 단계별 OTel/MDC 캡처·복원 코드, 두 storage 를 동시에 챙겨야 하는 이유, fallback 정책 같은 디테일은 별도 문서에서 다룬다.
[Outbox 채널 디스패치](outbox-channel-dispatch)

### 폴링 폴백 주기

|                Worker                 | 기본 주기  |
|:-------------------------------------:|:------:|
|   `OutboxWorker` (payment-service)    | 5000ms |
| `StockOutboxWorker` (payment-service) | 5000ms |
| `PgOutboxPollingWorker` (pg-service)  | 2000ms |

pg-service 만 짧은 이유는 self-loop retry 로 메시지가 시간 축에 분산되어 있어 즉시 발행 실패 시 빨리 회수해야 하기 때문이다.
두 패턴 모두 정상 환경에서는 즉시 경로가 일하고, 서버 장애 상황을 제외하면 폴링은 거의 발생하지 않는다.

---

## claimToInFlight — 다중 Worker 선점 방지

`payment_outbox` 의 핵심 동시성 제어다.
값을 비교한 뒤에만 갱신하는 원자 UPDATE 패턴으로, 여러 인스턴스가 같은 PENDING row 를 동시에 보더라도 한 명만 IN_FLIGHT 로 전이하도록 보장한다.

원자 UPDATE 한 줄로 표현된다.

```sql
UPDATE payment_outbox
SET status       = 'IN_FLIGHT',
    in_flight_at = NOW()
WHERE order_id = ?
  AND status = 'PENDING'
  AND (next_retry_at IS NULL OR next_retry_at <= NOW())
```

WHERE 절 3 조건이 모두 핵심이다.

- `status = 'PENDING'` — 두 Worker가 같은 row 를 둘 다 선점하지 못하도록 막음
- `next_retry_at <= NOW()` — retry 백오프 시각 가드, 시간 안 됐으면 픽업 안 함
- WHERE 절이 빠지거나 status 만 있으면 retry 가드가 없어 백오프가 무효화됨

호출 측은 영향 받은 row 수로 선점 성공 여부를 판단한다.

- updated = 1 → 선점 성공, 발행 진행
- updated = 0 → 다른 Worker가 이미 처리 중이거나 retry 시각 미도달, 즉시 return

이 패턴은 별도 락을 잡지 않으므로 Worker 크래시 시 락이 영구히 걸리는 위험이 없다.

---

## In-flight 타임아웃 회수

Worker가 IN_FLIGHT 로 선점한 직후 프로세스가 죽으면, row 는 IN_FLIGHT 로 영원히 남아 다른 Worker가 픽업하지 못한다.

`OutboxWorker` 의 첫 단계가 이 회수를 담당한다.

```sql
UPDATE payment_outbox
SET status = 'PENDING'
WHERE status = 'IN_FLIGHT'
  AND in_flight_at < NOW() - INTERVAL N MINUTE
```

기본값은 5분으로, 한 Worker가 5분 안에 발행을 끝내지 못하면 다른 Worker가 PENDING 으로 되돌려 재발행한다.

- Worker 크래시 / 강제 종료 시 자동 회복
- Kafka producer 가 broker 응답을 못 받고 멈춰도 자동 회복
- 5분 타임아웃을 길게 잡으면 중복 발행 가능성이 줄지만 회복도 느려짐 — 트레이드오프

---

## Worker 발행 — broker ack 동기 대기

outbox 의 정합성은 단순히 row 를 픽업해 `KafkaTemplate.send` 를 호출하는 것만으로는 보장되지 않는다.
`send()` 는 producer 내부 버퍼에 record 를 적재하고 즉시 리턴하는 **비동기 호출**이라 broker 가 실제로 받았는지 그 시점에는 알 수 없다.

```mermaid
flowchart LR
    Pickup[outbox row 픽업 IN_FLIGHT 선점] --> Send[KafkaTemplate.send 비동기 호출]
    Send --> Wait[broker ack 동기 대기 .get timeout]
    Wait -->|ack 성공| Mark[outbox 상태 전이 DONE / processedAt]
    Wait -->|ack 실패 / 타임아웃| Throw[예외 전파 outbox 롤백 / 재시도]
```

발행 코드 4지점 모두 같은 패턴이다.

```java
void example() {
    template.send(topic, key, payload).get(sendTimeoutMillis, TimeUnit.MILLISECONDS);
}
```

|                            위치                            |        역할         |
|:--------------------------------------------------------:|:-----------------:|
|      `payment-service` `KafkaMessagePublisher.send`      | payment_outbox 발행 |
|    `payment-service` `StockOutboxKafkaPublisher.send`    |  stock_outbox 발행  |
| `payment-service` `PaymentConfirmDlqKafkaPublisher.send` |  결과 처리 영구 실패 격리   |
|           `pg-service` `PgEventPublisher.send`           |   pg_outbox 발행    |

`.get(timeout)` 을 빼면 Worker 는 broker 가 못 받았어도 outbox 를 DONE 으로 전이시키므로 메시지 유실 경로가 열린다.
대기에 진입한 뒤 timeout 초과 / ack 실패 / broker 다운 어느 경우든 예외가 전파되어 트랜잭션이 롤백되거나 다음 폴링 cycle 에서 재시도되므로,
**at-least-once 의 핵심 장치**가 된다.

### 가상 스레드 시너지

`CompletableFuture.get` 은 `LockSupport.park` 기반이라 가상 스레드가 캐리어(플랫폼) 스레드를 양보(unmount)한다.
broker ack 를 기다리는 동안 OS 스레드는 다른 가상 스레드를 옮겨 태우므로, outbox row 1건당 가상 스레드 1개 띄워도 OS 스레드 점유는 캐리어 풀 크기에 한정된다.

따라서 비동기 callback 패턴(`whenComplete`)으로 가도 throughput 이득이 없고, 트랜잭션 경계와 코드 명료성만 잃는다.
**동기 `.get(timeout)` 자체가 정답**에 가깝다.

### pinning 주의

Kafka producer 클라이언트 내부에는 historically `synchronized` 블록이 일부 남아 있어 가상 스레드가 캐리어에 **pin** 될 수 있다.
부하 측정에서 throughput 이 예상보다 저조하면 다음 JVM 옵션으로 pin 발생을 진단한다.

```
-Djdk.tracePinnedThreads=full
```

Java 24/25 에서 `synchronized` pinning 이 상당 부분 해소되어 향후 자연스럽게 사라질 항목이다.

---

## 세 모델 비교 — 메커니즘 한눈에

|        항목         |            `payment_outbox`            |              `pg_outbox`               |            `stock_outbox`            |
|:-----------------:|:--------------------------------------:|:--------------------------------------:|:------------------------------------:|
|       상태 모델       |          4상태 enum + retry 카운트          |  processedAt + availableAt + attempt   | pg_outbox 동격 9컬럼 (실용상 processedAt 만) |
|   다중 Worker 선점    |          있음 (claimToInFlight)          |        availableAt 시간 격리로 자연 분산        |   단일 outboxId 진입 + processedAt 멱등    |
| in-flight 타임아웃 회수 | 있음 (5분 기본) — retry 카운트 +1 후 PENDING 복귀 |       없음 — availableAt 재설정으로 해결        |       없음 — 사실 통지라 retry 의미 작음        |
|     retry 백오프     |   RDB row + retry 카운트 + nextRetryAt    |   RDB row + availableAt + attempt 헤더   |              거의 사용 안 함               |
|    즉시 발행 entry    |            AFTER_COMMIT 리스너            | in-memory channel + VT consumer Worker |           AFTER_COMMIT 리스너           |
|   폴링 폴백 Worker    |           OutboxWorker (5초)            |       PgOutboxPollingWorker (2초)       |        StockOutboxWorker (5초)        |

---

## 관련 위키

본 문서는 outbox 의 발행 보장 메커니즘을 다룬다.
발행 후 소비 측 멱등 / 분산 트레이스 전파는 별도 문서를 참조한다.

- [`outbox-channel-dispatch`](outbox-channel-dispatch) — 패턴 B 상세 (pg-service 의 in-memory channel + OTel/MDC 명시적 핸드오프)
- [`message-delivery-and-dedupe`](message-delivery-and-dedupe) — at-least-once 보장 + 소비자 측 멱등성 + DLQ
- [`trace-propagation`](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파
- [`event-driven-choreography`](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스

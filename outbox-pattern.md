# Transactional Outbox 패턴

> 🚧 **Phase 6 작업 중 — 일부 미반영**: 본 페이지 일부 결정 / 구현이 아직 코드와 정합 안 맞을 수 있다.

> RDB 변경과 Kafka 메시지 발행을 같은 트랜잭션으로 묶어야 한다.  
> 둘을 한 분산 트랜잭션에 묶지 않고, 발행 의도를 같은 RDB 의 outbox row 로 적어두고 Worker가 발행을 보장하는 패턴을 사용한다.  
> 본 프로젝트의 두 outbox 모델(payment / pg) 과 발행 메커니즘을 다룬다.  
> 발행 보장의 다른 변형(payment-service confirmed → stock-committed 의 Kafka EOS) 은 [
`message-delivery-and-dedupe`](message-delivery-and-dedupe) 에서 다룬다.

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

## 두 모델 — 도메인 요구별 모델 정밀도

이 프로젝트에는 outbox 가 두 개 있다.

|        모델        |       위치        |                                                발행 토픽                                                 |                          특징                          |
|:----------------:|:---------------:|:----------------------------------------------------------------------------------------------------:|:----------------------------------------------------:|
| `payment_outbox` | payment-service |                                      `payment.commands.confirm`                                      | 4상태 머신 (PENDING / IN_FLIGHT / DONE / FAILED) + 선점 방식 |
|   `pg_outbox`    |   pg-service    | `payment.commands.confirm` (self-loop) / `payment.events.confirmed` / `payment.commands.confirm.dlq` |     processedAt + availableAt + self-loop retry      |

각 모델의 자세한 메커니즘은 아래 전용 섹션에서 다루며, 마지막 [두 모델 비교 — 메커니즘 요약](#두-모델-비교--메커니즘-한눈에) 표에서 한눈에 비교한다.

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
- 발행 실패는 TX 롤백으로 PENDING 유지 → 다음 cycle 재시도. worker 가 IN_FLIGHT 로 잡고 죽으면 일정 시간 이후 타임아웃 회수가 백오프 적용해 PENDING 으로 되돌림
- 결제 명령은 무조건 발행돼야 하므로 자동 FAILED 종결은 사실상 도달하지 않는다 — retry 카운트는 백오프 강도 조절과 운영 알람용으로 고려 중

### 발행 흐름

```mermaid
flowchart LR
    Insert[confirm TX 내 payment_outbox INSERT status=PENDING]
    Insert --> Worker[OutboxWorker / AFTER_COMMIT claim -> IN_FLIGHT]
    Worker --> Pub[Kafka 발행]
    Pub -->|성공| Done[toDone: status=DONE]
    Pub -->|실패| Rollback[TX 롤백 -> PENDING, 다음 cycle 재시도]
    Worker -.->|worker 죽음| Stuck[IN_FLIGHT 타임아웃 초과]
    Stuck --> Recover[타임아웃 회수: 백오프 적용 후 PENDING]
    Recover --> Worker
```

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

self-loop retry 는 같은 row 의 발행 시각 갱신이 아니라 **새 row 적재 + 자기 자신이 다시 소비**다.
retry 카운트는 메시지 헤더 `attempt` 에 동행해 다음 처리 때 그대로 사용된다.

---

## stock-committed 발행은 outbox 가 아니다 — Kafka EOS

재고 확정 통지(`payment.events.stock-committed`) 는 outbox 패턴이 아니라 Kafka EOS 로 발행한다.
payment-service confirmed consumer 의 RDB 변경과 같은 Kafka 트랜잭션 단위로 묶이며, 자세한 동작은 [
`message-delivery-and-dedupe`](message-delivery-and-dedupe) 의 payment-service 섹션을 참조한다.

> 도메인 룰: 발행 후속에 외부 부수효과(PG 벤더 호출 등) 가 없고 RDB 변경 + Kafka 발행만 있는 경로는 Kafka EOS 가 정합. outbox 와 EOS 는 발행 보장의 두 변형이며 도메인 요구로
> 선택한다.

---

## 즉시 발행 + 폴링 폴백 — 두 entry point 패턴

두 outbox 모두 두 가지 발행 entry point 를 갖지만, 즉시 경로의 메커니즘은 서로 다르다.

### 패턴 A — AFTER_COMMIT 리스너 (payment_outbox)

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

|                Worker                | 기본 주기  |
|:------------------------------------:|:------:|
|   `OutboxWorker` (payment-service)   | 5000ms |
| `PgOutboxPollingWorker` (pg-service) | 2000ms |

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
  AND in_flight_at < NOW() - INTERVAL N SECOND
```

짧은 타임아웃(수십 초) 으로 worker 크래시 / broker ack 미수신을 빠르게 회수한다.
타임아웃이 짧으면 worker A 의 정상 발행 도중 worker B 가 끼어들어 중복 발행할 위험이 있지만,
컨슈머에서 멱등성을 보장하여 중복 발행은 컨슈머에서 흡수된다.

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

두 발행 지점 모두 같은 패턴이다.

```java
void example() {
    template.send(topic, key, payload).get(sendTimeoutMillis, TimeUnit.MILLISECONDS);
}
```

|                       위치                       |        역할         |
|:----------------------------------------------:|:-----------------:|
| `payment-service` `KafkaMessagePublisher.send` | payment_outbox 발행 |
|      `pg-service` `PgEventPublisher.send`      |   pg_outbox 발행    |

broker ack 수신 후에만 outbox 를 발행 완료로 마킹하도록 진행했다.
만약 `.get(timeout)` 을 생략하면 ack 도 받기 전에 outbox 가 DONE 으로 전이되어 broker 가 받지 않은 메시지가 발행 완료로 기록될 수 있다.
ack 실패 / 타임아웃 / broker 다운 어느 경우든 예외가 트랜잭션을 롤백시키거나 다음 폴링 cycle 에서 재시도되므로 **at-least-once 의 핵심 장치**다.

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

## 두 모델 비교 — 메커니즘 한눈에

|        항목         |            `payment_outbox`            |              `pg_outbox`               |
|:-----------------:|:--------------------------------------:|:--------------------------------------:|
|       상태 모델       |          4상태 enum + retry 카운트          |  processedAt + availableAt + attempt   |
|   다중 Worker 선점    |          있음 (claimToInFlight)          |        availableAt 시간 격리로 자연 분산        |
| in-flight 타임아웃 회수 | 있음 (5분 기본) — retry 카운트 +1 후 PENDING 복귀 |       없음 — availableAt 재설정으로 해결        |
|     retry 백오프     |   RDB row + retry 카운트 + nextRetryAt    |   RDB row + availableAt + attempt 헤더   |
|    즉시 발행 entry    |            AFTER_COMMIT 리스너            | in-memory channel + VT consumer Worker |
|   폴링 폴백 Worker    |           OutboxWorker (5초)            |       PgOutboxPollingWorker (2초)       |

---

## 관련 위키

본 문서는 outbox 의 발행 보장 메커니즘을 다룬다.
발행 후 소비 측 멱등 / 분산 트레이스 전파는 별도 문서를 참조한다.

- [`outbox-channel-dispatch`](outbox-channel-dispatch) — 패턴 B 상세 (pg-service 의 in-memory channel + OTel/MDC 명시적 핸드오프)
- [`message-delivery-and-dedupe`](message-delivery-and-dedupe) — at-least-once 보장 + 소비자 측 멱등성 + DLQ
- [`trace-propagation`](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파
- [`event-driven-choreography`](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스

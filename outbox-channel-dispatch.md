# Outbox 채널 디스패치 — pg-service 패턴 B 상세

> [Outbox 패턴](outbox-pattern) 의 즉시 발행 entry point 중 패턴 B (In-memory channel) 의 상세 메커니즘을 다룬다.  
> Kafka consumer 스레드와 outbox 발행 Worker를 `BlockingQueue` 로 분리하면서,  
> 분리 과정에서 OTel / MDC 컨텍스트가 끊기지 않도록 명시적으로 캡처·복원하는 구조가 핵심이다.

---

## 메시지 생명주기

채널 디스패치는 Kafka consumer 와 publisher 사이를 in-memory 큐로 분리한다.
한 메시지가 broker 에서 들어와 다시 broker 로 publish 되기까지의 정상 흐름은 5단계이며, 어느 단계에서 죽어도 RDB `pg_outbox` 가 SoT 라 폴링 폴백이 회수한다.

```mermaid
sequenceDiagram
    participant Broker as Kafka broker
    participant Consumer as consumer thread
    participant DB as RDB (pg_inbox + pg_outbox)
    participant Channel as PgOutboxChannel
    participant Worker as PgOutboxImmediateWorker (VT × N)
    participant Relay as relayExecutor (VT)
    participant Polling as PgOutboxPollingWorker
    Note over Broker,Relay: 정상 경로
    Broker ->> Consumer: ① poll() — 메시지 수신
    Consumer ->> DB: ② pg_inbox 처리 + pg_outbox INSERT
    DB -->> Consumer: 트랜잭션 commit
    Consumer ->> Channel: ③ AFTER_COMMIT → OutboxJob offer<br/>(outboxId + OTel/MDC 캡처본)
    Consumer ->> Broker: offset commit (consumer 즉시 다음 poll)
    Worker ->> Channel: ④ take()
    Worker ->> Relay: submit(relayWithContext)
    Relay ->> Relay: OTel/MDC 복원
    Relay ->> Broker: ⑤ KafkaTemplate.send().get(timeout)
    Broker -->> Relay: ack
    Relay ->> DB: pg_outbox.processed_at 마킹
    Note over DB,Polling: 폴백 경로 — ③~⑤ 어느 곳에서 죽거나 마킹 전 실패 시
    Polling ->> DB: ⑥ ≤ 2s 주기 스캔<br/>(processed_at IS NULL<br/>AND available_at ≤ NOW)
    DB -->> Polling: 미처리 row
    Polling ->> Relay: relay(id) 직접 호출 → ⑤ 와 동일 흐름 반복
```

| 단계 |     이름      | 정상 동작                                                                      | 실패 시                                                            |
|:--:|:-----------:|:---------------------------------------------------------------------------|:----------------------------------------------------------------|
| ①  | consumer 수신 | broker `poll()`                                                            | Kafka 자체가 재전송                                                   |
| ②  |   RDB 진입    | `pg_inbox` 처리 + `pg_outbox` INSERT 트랜잭션 commit                             | 트랜잭션 롤백 → consumer 가 재처리                                        |
| ③  |    채널 적재    | `AFTER_COMMIT` 이벤트가 `OutboxJob` 을 채널에 offer — consumer 는 즉시 다음 `poll()`    | 적재 실패 / 채널 휘발 → RDB row 는 남아 폴링이 회수                             |
| ④  |  Worker 인계  | VT Worker 가 `take()` → `relayExecutor` 에 submit                            | 워커 크래시 → 채널이 잃은 항목도 RDB 에서 폴링이 회수                               |
| ⑤  |   발행 + 종결   | OTel/MDC 복원 → `KafkaTemplate.send().get(timeout)` → 성공 시 `processed_at` 마킹 | send 실패 / 마킹 전 크래시 → `processed_at` 미기록 → 폴링이 재시도 (4회 초과 시 DLQ) |

`PgOutboxPollingWorker` 가 `processedAt IS NULL AND availableAt <= NOW` 조건으로 ≤ 2s 주기마다 미처리 row 를 회수한다.

---

## 컨슘 단계와 프로듀스 단계 사이에 큐를 둔 이유

**한 스레드가 두 단계를 같이 수행하면 producer ack 가 consumer poll 을 막기 때문이다.**

- consumer thread: 채널로 넘기고 컨슘만 수행
- 채널과 워커: 컨슘과 프로듀스를 다른 스레드로 갈라 두는 분기점 장치
- 워커 가상 스레드: 실제 프로듀스 행위 담당

consumer 가 같은 스레드에서 직접 publish 하면 다음 연쇄가 일어난다.

- broker ack (평균 ms~수십ms, 최악 10초) 까지 같은 스레드가 묶임
- 그 동안 다음 `poll()` 호출 불가 → lag 누적
- 누적이 `max.poll.interval.ms` 초과 시 파티션 리밸런스 발동

---

## 대안 한 줄 요약

| 옵션                                         | 한 줄                                                                          | 코드 위치                                                       |
|:-------------------------------------------|:-----------------------------------------------------------------------------|:------------------------------------------------------------|
| 대안 1 — `@Async` + ContextAware executor    | Spring `@Async` + VT-per-task executor, 래퍼가 OTel/MDC 자동 캡처                   | payment-service `AsyncConfig.outboxRelayExecutor` (이미 사용 중) |
| 대안 2 — Reactor / WebFlux (`reactor-kafka`) | `Mono` / `Flux` 비동기 합성 + `KafkaSender` 가 자체 backpressure / 컨슈머 분리 담당         | 미도입 — Reactor 컨벤션 도입 및 학습 필요                                |
| 채널 디스패치 (채택)                               | `LinkedBlockingQueue` + VT Worker 명시적 분리, OTel Context 를 `OutboxJob` 에 함께 전송 | pg-service `PgOutboxChannel` + `PgOutboxImmediateWorker`    |
| 대안 3 — CDC (Debezium) outbox relay         | Kafka Connect SMT 가 `pg_outbox` binlog 를 읽어 직접 발행                            | 미도입 — 인프라 추가 필요                                             |

네 옵션 모두 consumer 스레드 즉시 해방은 만족할 수 있다.

- 대안 1 — 같은 코드베이스의 payment-service 가 이미 검증한 형태
- 대안 2 — 실무에서 가장 흔한 reactive 발행 스택
- 채널 디스패치 — bounded queue + VT Worker N 으로 직접 구성, 컨텍스트 전파를 코드로 명시
- 대안 3 — 대규모 환경의 업계 표준

---

## 상세 비교

|           평가 축           |                             대안 1 (`@Async`)                              |                    대안 2 (Reactor)                    |                                                               채널 디스패치                                                                |         대안 3 (CDC)          |
|:------------------------:|:------------------------------------------------------------------------:|:----------------------------------------------------:|:------------------------------------------------------------------------------------------------------------------------------------:|:---------------------------:|
| **컨텍스트 전파 (OTel + MDC)** |                 executor 래퍼가 submit 시점에 캡처해 작업 안에서 자동 복원                 | Reactor Context 가 chain 안에서 자동 전달 (chain 밖으로 나가면 끊김) |                                                `OutboxJob` 에 캡처본을 동봉해 Worker 에서 직접 복원                                                | Connect SMT 에서 헤더 매핑을 따로 구성 |
|      **한도 / 백프레셔**       | VT-per-task 면 한도 부재 (ThreadPoolTaskExecutor 로 바꾸면 `queueCapacity` 설정 가능) |         subscriber demand 모델이라 chain 자체가 제어          |                           `LinkedBlockingQueue` capacity 1024 가 1차 한도 — 차면 offer false → 폴링 폴백이 RDB 에서 회수                            |   Connect 자체 lag 으로 간접 관측   |
|  **graceful shutdown**   |                 executor `awaitTermination` 으로 잔여 작업 대기                  |           `Disposable.dispose` 로 chain 해제            | `SmartLifecycle.stop` 이 drain timeout 안에서 채널을 비우고 이미 broker 로 send 된 publish 가 ack 받을 때까지 대기 — timeout 안에 못 비운 잔여는 RDB 폴링이 다음 부팅에 회수 |      Connect 클러스터 측 책임      |
|        **코드베이스**         |                           명령형 + 가상 스레드 컨벤션과 일치                           |          혼자 reactive 라 명령형 / VT 와 호환 비용 발생           |                                                         명령형 + 가상 스레드 컨벤션과 일치                                                         |        N/A (외부 인프라)         |
|        **운영 비용**         |                           Spring 표준이라 추가 학습 0                            |       Reactor 학습 + 도메인 코드까지 reactive 로 끌고 가야 함       |                                                     Channel + Worker 직접 관리 코드 추가                                                     |  Kafka Connect 클러스터 운영 추가   |

### 채택 근거

채널 디스패치를 택한 사유 세 가지.

- **백프레셔**: 큐 최대 크기와 워커 숫자를 조절하여 속도 조절 가능
- **운영 신호 직접 노출**: 큐 크기 / Worker 활성 수를 메트릭으로 표현 가능
- **graceful shutdown**: drain timeout 안에서 채널을 비우고 이미 송신한 publish 가 ack 받을 때까지 대기, timeout 안에 못 비운 잔여는 RDB 폴백이 다음 부팅에 회수

### 다른 옵션이 떨어진 이유

- **대안 1 (`@Async` + ContextAware executor)**: payment-service 가 같은 구조로 사용 중이나 아래 단점 존재
    - payment 의 입력은 HTTP 요청 스레드라 발행이 단순하고 백프레셔도 WAS 레벨에서 자연 형성
    - pg-service 는 Kafka consumer + self-retry + 지연 발행이 겹쳐 운영 요구가 한 단계 더 큼
- **대안 2 (Reactor)**: 백프레셔 / 컨텍스트 전파 / 종료 처리 모두 잘 짜여 있는 실무 표준 reactive 스택
    - 하지만 본 코드베이스가 MVC + 가상 스레드라, outbox 한 경로를 위해 Reactor 컨벤션으로의 변경 비용 및 러닝 커브 발생
- **대안 3 (CDC)**: 트래픽이 채널 + 폴링 폴백 한계를 넘으면 재검토 대상
    - 현재로선 학습 비용 + Kafka Connect 클러스터 운영 부담이 합산 이득보다 큼

### 왜 VT 무한 발급으로 안 갔나

VT 가 값싸다면 채널과 워커 없이 매 작업마다 `Thread.startVirtualThread(() -> publish())` 로 새로 띄우는 형태가 더 단순해 보인다.
그러나 이 형태는 네 가지 운영 수단을 함께 잃는다.

|          기준           |                                  VT 무한 발급 (안 됨)                                  |                            채널 + 워커 N (채택)                            |
|:---------------------:|:--------------------------------------------------------------------------------:|:--------------------------------------------------------------------:|
|       **백프레셔**        | 사실상 unbounded queue — publish 가 느리면 VT 가 한도 없이 쌓여 메모리 / Kafka buffer / DB 커넥션 압박 |              채널 capacity 1024 가 상한 — 초과 시 RDB 폴링 폴백이 회수              |
|        **관측성**        |                  활성 VT 수 / 송신 중 건수 / 대기열 깊이 어느 것도 메트릭으로 노출 안 됨                   |                    큐 깊이를 Micrometer gauge 로 직접 노출                    |
| **graceful shutdown** |                   "송신 중인 publish 가 ack 받을 때까지 대기" 를 표현할 자리 없음                    | `SmartLifecycle.stop` 이 채널 drain → `awaitTermination` 으로 ack 대기 → 종료 |
|       **회복 경로**       |                        VT 가 예외로 죽으면 그 안의 발행 작업이 흔적 없이 사라짐                        |                 RDB outbox row 가 SoT 라서 폴링 폴백이 자동 회수                 |

VT 의 값싼 인스턴스화는 활용하되 발급 폭은 채널 capacity (1024) 와 worker-count 두 설정으로 통제한다.

---

## 토폴로지

```mermaid
flowchart LR
    Consumer[Kafka consumer 스레드<br/>OTel context 캡처] -->|offer| Channel[PgOutboxChannel<br/>LinkedBlockingQueue]
    Channel -->|take| Worker[PgOutboxImmediateWorker<br/>VT consumer loop]
    Worker --> Relay[PgOutboxRelayService.relay]
    Sched[Scheduled PgOutboxPollingWorker] -->|폴백 경로| Relay
```

---

## 단계별 상세 흐름

### 1단계 — offer (consumer 스레드)

Kafka consumer 스레드가 `pg_inbox` 처리 + `pg_outbox` INSERT 트랜잭션을 커밋한 직후 `PgOutboxChannel` 에 `OutboxJob` 을 적재한다.

### OutboxJob 필드

|                          필드                          | 의미                                                                             |
|:----------------------------------------------------:|:-------------------------------------------------------------------------------|
|                  `outboxId` (Long)                   | 발행할 `pg_outbox` row 의 PK. Worker 가 이 id 로 RDB 에서 페이로드를 조회                      |
|  `otelContext` (`io.opentelemetry.context.Context`)  | 현재 스레드의 OTel Context. W3C `traceparent` 식별자가 들어있는 객체를 `Context.current()` 로 캡처 |
| `snapshot` (`io.micrometer.context.ContextSnapshot`) | MDC 등 ThreadLocal 컨텍스트의 스냅샷. `traceid` / `spanid` 같은 로그용 키도 포함                 |

### 2단계 — take (Worker 스레드)

`PgOutboxImmediateWorker` (가상 스레드 consumer loop) 가 `channel.take()` 로 `OutboxJob` 을 가져온다.
큐가 비어있으면 워커 스레드는 그 자리에서 멈춰 새 항목이 들어올 때까지 기다린다.

이 시점 Worker 스레드의 ThreadLocal은 비어있기 때문에, `OutboxJob` 안의 컨텍스트로 덮어쓴다.

```java
private void relayWithContext(OutboxJob job) {
    try (
            ContextSnapshot.Scope mdcScope = job.snapshot().setThreadLocals();
            Scope otelScope = job.otelContext().makeCurrent()
    ) {
        relay(job.outboxId());
    }
}
```

- `setThreadLocals()` — Micrometer 가 캡처한 모든 ThreadLocal 을 Worker 스레드에 복원 (MDC 의 `traceid`, `spanid` 등)
- `makeCurrent()` — OTel Context 를 Worker 스레드의 현재 컨텍스트로 활성화
- 블록 종료 시 — try-with-resources 가 두 Scope 를 자동으로 닫음
    - Worker 스레드의 ThreadLocal 이 다시 비워져 다음 take 가 깨끗한 상태에서 시작

### 3단계 — 발행 + 종결 (복원된 컨텍스트 안에서)

복원된 컨텍스트 안에서 `PgOutboxRelayService.relay(id)` 가 outbox row 를 조회해 `KafkaTemplate.send` 를 호출하고,
성공 시 `processed_at` 을 마킹해 RDB 에 저장한다.

- 조회 시 row 없거나 `processedAt != null` 이면 no-op (이미 처리됨)
- `availableAt > now` 면 skip (지연 발행 대기 시각 미도달)
- `send` 실패 시 예외 전파 + row 미갱신 → 다음 폴링이 재시도
- 성공 시 `outbox.markProcessed(now)` + `repository.save()` 로 `processed_at` 기록

`spring.kafka.template.observation-enabled=true` 설정 덕에 OTel Context 의 `traceparent` 가 Kafka 메시지 헤더에 자동 주입된다.
다음 hop 의 consumer 가 같은 traceId 로 처리를 이어간다.

---

## 장애 / 폴백 시나리오

채널은 fast-path, RDB `pg_outbox`를 SoT (Source of Truth)로 사용한다.
`PgOutboxPollingWorker` 가 `processedAt IS NULL AND availableAt <= NOW` 조건으로 미처리 row 를 회수하므로, 장애 발생 시에도 메시지가 손실되지 않는다.

|       시나리오        |        채널 상태        | 회수 경로                                                                                   |        회수 지연         |
|:-----------------:|:-------------------:|:----------------------------------------------------------------------------------------|:--------------------:|
|  큐 full (적재 실패)   |    신규 항목 reject     | `OutboxReadyEventHandler` 가 적재 실패 로그 → `PgOutboxPollingWorker` 가 다음 tick 에 RDB 에서 직접 픽업 |   폴링 주기 1회 (≤ 2s)    |
|      JVM 재시작      |        채널 휘발        | 재기동 후 `PgOutboxPollingWorker` 가 미처리 row 픽업                                              |      부팅 + 폴링 1회      |
|  Worker 크래시 / 정지  |   채널 유지, take 정지    | `SmartLifecycle` 종료 시 drain 시도, drain 못 한 항목은 RDB 에 남아 폴링 폴백이 회수                        |   폴링 주기 1회 (≤ 2s)    |
| Kafka publish 실패  |  take 성공, send 예외   | `processedAt` 미기록 → 같은 row 가 다음 폴링에서 재발행, 4회 초과 시 DLQ                                   |   폴링 주기 1회 (≤ 2s)    |
| PG 5xx self-retry | take 후 self-publish | `pg_outbox.available_at` 에 backoff 시각 박힘 → 그 시각 이후 폴링이 픽업                               | `available_at` 까지 대기 |

### 관련 설정

|                      키                       | 기본값  | 의미                                                 |
|:--------------------------------------------:|:----:|:---------------------------------------------------|
|         `pg.outbox.channel.capacity`         | 1024 | `PgOutboxChannel` 의 `LinkedBlockingQueue` capacity |
| `pg.scheduler.polling-worker.fixed-delay-ms` | 2000 | `PgOutboxPollingWorker` `@Scheduled` 주기            |
|   `pg.scheduler.polling-worker.batch-size`   |  10  | 한 번 polling 에서 픽업할 row 수                           |

채널 capacity 가 작아도 폴링 폴백이 받쳐주므로 메시지 손실 위험은 없다.
오히려 큐를 작게 잡아 메모리 부담을 줄일 여지가 있다.

---

## 관련 위키

- [Outbox 패턴](outbox-pattern) — 발행 보장 메커니즘 전반과 세 모델(payment / pg / stock) 비교
- [분산 트레이싱](trace-propagation) — OTel context 전파 일반론과 hop 별 메커니즘
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) — at-least-once + 멱등 소비 + DLQ

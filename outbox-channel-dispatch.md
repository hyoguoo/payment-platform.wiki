# Outbox 채널 디스패치 — pg-service 패턴 B 상세

> [Outbox 패턴](outbox-pattern) 의 즉시 발행 entry point 중 **패턴 B (In-memory channel)** 의 상세 메커니즘을 다룬다.
> Kafka consumer 스레드와 outbox 발행 워커를 `BlockingQueue` 로 분리하면서, 분리 과정에서 OTel / MDC 컨텍스트가 끊기지 않도록 명시적으로 캡처·복원하는 구조가 핵심이다.

---

## 배경 — 왜 패턴 A 가 아닌가

pg-service 의 outbox 발행은 Kafka consumer 스레드 안에서 트리거된다.
Kafka consumer 스레드는 broker 에서 메시지를 polling 해 가져오는 전용 스레드인데, 이 스레드가 한 메시지 처리(트랜잭션 + 발행)를 끝내기 전에는 다음 메시지를 받지 못한다.
따라서 consumer 스레드 안에서 `KafkaTemplate.send` 까지 직접 호출하면 그동안 새 메시지 수신이 막히고 consumer lag 이 쌓인다.
발행 작업을 다른 스레드로 위임이 필수다.

위임 방법은 두 가지다.

- 패턴 A — `@Async + @TransactionalEventListener` (Spring 자동 wiring)
- 패턴 B — `BlockingQueue` + 워커 스레드 (명시적 분리)

pg-service 가 패턴 B 를 택한 이유는 **OTel Context 전파의 신뢰성** 때문이다.
자세한 사정은 [왜 명시적 캡처 / 복원이 필요한가](#왜-명시적-캡처--복원이-필요한가) 절에서 다룬다.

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

## 흐름 — 단계별 풀이

### 1단계 — offer (consumer 스레드에서)

Kafka consumer 스레드가 `pg_inbox` 처리 + `pg_outbox` INSERT 트랜잭션을 커밋한 직후, `OutboxJob` 한 개를 큐에 비차단 삽입한다.
`OutboxJob` 은 다음 세 가지를 묶은 record 다.

|                          필드                          |                                       의미                                       |
|:----------------------------------------------------:|:------------------------------------------------------------------------------:|
|                  `outboxId` (Long)                   |           발행할 `pg_outbox` row 의 PK. 워커가 이 id 로 RDB 에서 발행할 페이로드를 조회한다           |
|  `otelContext` (`io.opentelemetry.context.Context`)  | 현재 스레드의 OTel Context. W3C `traceparent` 식별자가 들어있는 객체를 `Context.current()` 로 캡처 |
| `snapshot` (`io.micrometer.context.ContextSnapshot`) |         MDC 등 ThreadLocal 컨텍스트의 스냅샷. `traceid` / `spanid` 같은 로그용 키도 포함         |

> **참고 — OTel Context 와 ContextSnapshot 은 왜 둘 다 필요한가**
>
> 두 객체가 다른 시스템의 ThreadLocal 을 가리킨다.
> OTel Context 는 OpenTelemetry SDK 의 trace 식별자 storage 이고,
> ContextSnapshot 은 Micrometer 의 통합 추상화로 MDC 같은 다른 ThreadLocal 도 포함한다.
> 두 storage 가 별개라서 한쪽만 챙기면 다른 한쪽이 끊긴다 — Tempo 트레이스와 Loki 로그가 서로 다른 traceId 로 찍히는 결과가 나온다.

### 2단계 — take + 복원 (워커 스레드에서)

`PgOutboxImmediateWorker` (가상 스레드 consumer loop) 가 큐에서 `OutboxJob` 을 차단 대기로 받아온다.
이때 워커 스레드 자신은 ThreadLocal 이 비어있는 상태다 — 가상 스레드는 새로 생성될 때마다 부모 스레드의 ThreadLocal 을 상속하지 않기 때문이다.
이 비어있는 ThreadLocal 두 곳을 `OutboxJob` 에 동봉된 컨텍스트로 덮어쓴다.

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

- `setThreadLocals()` — Micrometer 가 캡처한 모든 ThreadLocal 을 워커 스레드에 복원 (MDC 의 `traceid`, `spanid` 등)
- `makeCurrent()` — OTel Context 를 워커 스레드의 현재 컨텍스트로 활성화
- 블록 종료 시 — 두 Scope 가 자동으로 닫혀 워커 스레드의 ThreadLocal 이 다시 비워진 후 take 가 깨끗한 상태로 시작 (자바 try-with-resources 문법이 자동 close 를 보장)

### 3단계 — 발행 (복원된 컨텍스트 안에서)

복원된 컨텍스트 안에서 `PgOutboxRelayService.relay(id)` 가 호출되고, 그 안에서 `KafkaTemplate.send` 가 일어난다.
`spring.kafka.template.observation-enabled=true` 가 설정되어 있어 현재 OTel Context 의 `traceparent` 를 자동으로 Kafka 메시지 헤더에 주입한다.
다음 hop 의 consumer 가 같은 traceId 로 처리를 이어간다.

---

## 왜 명시적 캡처 / 복원이 필요한가

자동 wiring(`@Async` + `AFTER_COMMIT`) 만 의존하면 wiring 한 곳이 빠지거나 잘못되었을 때 traceparent 가 새 trace 로 끊긴다.
패턴 A 는 OTel Context 가 어디서 어떻게 따라가는지가 코드에 보이지 않고 Spring auto-config 에 위임된다 — 동작은 하지만 잘못되었을 때 추적이 어렵다.

실제로 도입 초기에 `payment.events.confirmed` 의 traceparent 가 끊기던 회귀가 발생했다.
OTel Context 를 `OutboxJob` 에 직접 박는 패턴 B 로 전환하면서 캡처 / 복원이 코드 위에 명시적으로 보이게 되어 근본 해소되었다.
즉 큐 분리는 비동기화의 수단인 동시에 **컨텍스트 전달을 코드로 통제 가능하게 만드는 구조적 장치**다.

---

## 큐 full 시 fallback

`offer` 가 false 를 반환하면 (큐 capacity 1024 초과) `PgOutboxPollingWorker` (2초 주기) 가 RDB `pg_outbox` 를 픽업해 발행한다.
즉 in-memory 큐는 fast-path 이고 RDB 가 SoT — 큐가 휘발해도 메시지는 사라지지 않는다.
이 fallback 경로 덕에 큐 capacity 가 작더라도 메시지 손실 위험이 없고, 큐를 작게 잡아 메모리 부담도 줄일 수 있다.

---

## 관련 위키

- [Outbox 패턴](outbox-pattern) — 발행 보장 메커니즘 전반과 세 모델(payment / pg / stock) 비교
- [분산 트레이싱](trace-propagation) — OTel context 전파 일반론과 hop 별 메커니즘
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) — at-least-once + 멱등 소비 + DLQ

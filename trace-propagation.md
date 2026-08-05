# 분산 트레이싱 — OTel + Kafka + 가상 스레드 컨텍스트 전파

> 본 문서는 컨텍스트 전파 경계와 추적 흐름의 단절을 방지하는 메커니즘을 다룸

![image](https://github.com/user-attachments/assets/0460199f-9af1-4f4b-a3bc-4e8c06146eb8)

---

## 사전 지식 요약

|      용어       |                                                  짧은 풀이                                                   |
|:---------------:|:------------------------------------------------------------------------------------------------------------:|
|      OTel       |                       OpenTelemetry — 관측성 표준 (트레이스 / 메트릭 / 로그 통합 SDK)                        |
|  OTel Context   | OTel SDK 가 발급한 `ThreadLocal` 객체에 담긴 trace 식별자. 현재 스레드가 어느 trace 의 어느 span 안에 있는지 |
|   traceparent   |                      W3C Trace Context 표준 헤더 — `00-{traceId}-{spanId}-{flags}` 형식                      |
|     traceId     |                                  분산 요청 전체에 걸쳐 유지되는 고유 식별자                                  |
|     spanId      |                                        한 hop 내부의 작업 단위 식별자                                        |
|   Observation   |                  Spring Framework 6 의 관측성 추상화 — Micrometer Tracing 이 OTel 로 export                  |
|       MDC       |      Mapped Diagnostic Context — SLF4J 가 발급한 `ThreadLocal` 객체에 담긴 로그 필드 map (`traceId` 등)      |
| 가상 스레드(VT) |                   Java 21 의 경량 스레드. 본 프로젝트는 외부 IO 대기가 많은 Worker에 사용                    |
|   ThreadLocal   |                       스레드마다 독립된 저장소. MDC / OTel Context 가 ThreadLocal 기반                       |

---

## 분산 트레이싱 필요 이유

한 결제 건이 다섯 개 서비스와 Kafka 토픽 3종을 거칠 때, 모든 로그에 같은 traceId 가 찍혀 있어야 사후 분석이 가능하다.

```
브라우저 -> gateway (traceparent 생성)
        -> payment-service (receive + Kafka producer 헤더 주입)
            -> kafka-topics: payment.commands.confirm / payment.events.confirmed / payment.events.stock-committed
                -> pg-service / product-service (consumer 헤더 -> MDC 복원)
                    -> 외부 PG / 내부 HTTP (traceparent 재주입)
                        -> user-service / 벤더 (헤더 수신)
```

---

## OTel + W3C Trace Context

프로젝트에서는 W3C Trace Context 표준의 `traceparent` 헤더를 사용한다.

|             컴포넌트             |                                 역할                                  |
|:--------------------------------:|:---------------------------------------------------------------------:|
| `micrometer-tracing-bridge-otel` |                   Micrometer Tracing → OTel 어댑터                    |
|  `opentelemetry-exporter-otlp`   |                   OTel → Tempo (관측 백엔드) export                   |
|     Spring Boot Observation      | 자동 wiring 으로 servlet / WebClient / RestClient / Kafka 측정 활성화 |

```mermaid
flowchart TD
    Req(["사용자 요청 (HTTP / Kafka)"])

    subgraph App["Spring Boot 애플리케이션 (하나의 서비스)"]
        Obs["1. Spring Boot Observation<br/>(작업 시작점 포착 / 측정 시작)"]:::spring
        Micro["Micrometer Tracing<br/>(스프링 공통 표준 규격)"]:::spring
        Bridge["2. micrometer-tracing-bridge-otel<br/>(Micrometer 포맷 → OTel 포맷 변환)"]:::adapter
        Export["3. opentelemetry-exporter-otlp<br/>(네트워크를 통해 데이터 전송)"]:::otel
        Obs --> Micro
        Micro -. " 통역 " .-> Bridge
        Bridge --> Export
    end

    Tempo[("Grafana Tempo<br/>(트레이스 백엔드)")]:::backend
    Req --> Obs
    Export ==>|" OTLP 프로토콜로<br/>Span 데이터 발송 "| Tempo
```

각 서비스는 OTel Exporter를 통해 요청 흐름에 대한 구조화된 요약 정보 (Span)를 Tempo로 전송하며, 상세한 텍스트 로그는 동일한 추적 식별자 (traceId)를 포함한 채 Loki에 적재된다.

---

## traceId 가 머무는 두 ThreadLocal

traceId가 애플리케이션 컨텍스트와 로그 모두에 존재해야 분산 트레이싱이 정상 동작한다.

- 실행 중인 스레드의 ThreadLocalMap 에는 traceId 가 두 개의 독립적인 entry 로 보관
- 새 가상 스레드를 생성하면 두 entry가 초기화
- 컨텍스트를 작업 객체에 포함하여 복원해야 traceId가 유지

```mermaid
flowchart LR
    subgraph Th1["Kafka consumer 스레드"]
        OT1["OTel Context entry<br/>traceparent: abc..."]
        MD1["MDC entry<br/>traceId: abc..."]
    end

    subgraph Th2["가상 스레드 Worker"]
        OT2["OTel Context entry<br/>비어있음 -> 명시 복원"]
        MD2["MDC entry<br/>비어있음 -> 명시 복원"]
    end

    Th1 -->|OutboxJob 에 두 컨텍스트 동봉<br/>Worker가 자기 스레드에 set 후 자동 원복| Th2
```

|    entry     |                          담는 정보                          |               사용 주체                |
|:------------:|:-----------------------------------------------------------:|:--------------------------------------:|
| OTel Context |     trace 식별자(traceId + spanId), span 계층, baggage      | OpenTelemetry SDK / Spring Observation |
|     MDC      | 로그 직렬화에 첨부할 key-value map (`traceId`, `spanid` 등) |            SLF4J / Logback             |

---

## 전파 경계

분산 트레이스는 스레드 경계 / 메시지 큐 / 외부 호출에서 끊길 수 있는데, SpringBoot 자동 wiring 으로 해결되는 경로와 명시 캡처 / 복원이 필요한 경로로 나뉜다.

```mermaid
flowchart LR
    classDef auto fill: #D5F5E3,stroke: #28B463,color: #000
    classDef explicit fill: #FEF5E7,stroke: #F39C12,color: #000

    subgraph Auto["자동 wiring (Spring / Boot)"]
        A1[Servlet 진입]:::auto
        A2[Kafka producer / consumer<br/>observation-enabled]:::auto
        A3[OpenFeign HTTP]:::auto
    end

    subgraph Manual["명시 캡처/복원 필요"]
        M1[가상 스레드<br/>ContextAwareVirtualThreadExecutors<br/>이중 래핑]:::explicit
        M2[in-memory channel pg-service<br/>OutboxJob 두 컨텍스트 동봉]:::explicit
    end

    A1 --> A2 --> M1
    M1 --> M2
    A2 --> A3
```

|          경계          |                           끊김 원인                           |                     본 프로젝트 대응                      |
|:----------------------:|:-------------------------------------------------------------:|:---------------------------------------------------------:|
|      Servlet 진입      |                             없음                              |            Spring Boot Observation 자동 wiring            |
|       Kafka 경계       |  `KafkaTemplate` / `@KafkaListener` 가 observation 설정 누락  | `spring.kafka.template/listener.observation-enabled=true` |
|    HTTP 어댑터 경계    | Feign / WebClient / RestClient 가 ObservationRegistry 미주입  |   Spring Cloud auto-config 의 ObservationRegistry 상속    |
|    가상 스레드 경계    | OTel Context / MDC 가 ThreadLocal 인데 VT 마다 새 ThreadLocal |      `ContextAwareVirtualThreadExecutors` 이중 래핑       |
| In-memory channel 경계 |           offer 시점 스레드 ↔ take 시점 스레드 분리           |           `ContextSnapshot` 명시적 캡처 / 복원            |

---

## Kafka 경계 — observation-enabled 설정

Spring Kafka 의 두 설정 한 줄이 traceparent 의 Kafka 헤더 자동 주입 / 추출을 활성화한다.

```yaml
spring:
  kafka:
    template:
      observation-enabled: true
    listener:
      observation-enabled: true
```

이 설정을 활성화하면 다음과 같이 동작한다. (기본 `ProducerFactory`에 적용)

- producer: `KafkaTemplate.send()` 가 현재 OTel Context 의 traceparent 를 메시지 헤더에 주입
- consumer: `@KafkaListener` 가 메시지 헤더의 traceparent 를 추출해 OTel Context 복원

단 자체 생성한 `ProducerFactory` 가 있다면 `ObservationRegistry` 를 명시적으로 wiring 해야 한다. (현 프로젝트 내 적용 완료)

---

## 가상 스레드 경계 — ContextAwareVirtualThreadExecutors

대표적인 끊김 위험 지점이 가상 스레드 경계다.

- OTel Context 와 MDC 는 모두 ThreadLocal 기반
- 새 가상 스레드를 생성하면 ThreadLocal 이 초기화되어 traceparent 가 유실

본 프로젝트는 두 ThreadLocal 을 모두 캡처 / 복원하는 헬퍼 클래스를 생성하여 사용하고 있다.

```java
public final class ContextAwareVirtualThreadExecutors {

    public static ExecutorService newWrappedVirtualThreadExecutor() {
        // OTel Context + MDC 이중 래핑
        // 두 ThreadLocal 객체는 서로 다른 라이브러리 소유라 양쪽 적용이 필수
    }
}
```

---

## In-memory channel 경계 — 명시적 캡처 / 복원

trace 식별자는 현재 스레드의 ThreadLocal 에 저장되므로, 처리가 다른 스레드로 위임될 때 자동으로 전파되지 않는데, pg-service가 이에 해당했다.

- Kafka consumer 스레드가 in-memory channel 에 작업을 추가하여 별도 VT Worker가 꺼내 발행하는 구조
- Worker는 초기화된 ThreadLocal로 시작
- 그대로 발행할 경우 새로운 traceId가 부여되어 기존 결제 흐름과 트레이스가 단절

때문에 컨텍스트를 작업 객체에 포함시켜, 꺼내오는 순간 복구화는 방식으로 해결했다.

```mermaid
flowchart LR
    Consumer[Kafka consumer 스레드<br/>traceparent 보유] -->|offer 시점 캡처| Channel[PgOutboxChannel<br/>OutboxJob = outboxId + 컨텍스트 2개]
    Channel -->|take 시점 복원| Worker[PgOutboxImmediateWorker<br/>VT Worker]
    Worker -->|복원된 traceparent 로| Pub[Kafka producer]
```

---

## 폴링 Worker 회수 경계 — stored_traceparent RDB 복원

서버 크래시 등으로 인메모리 채널이 휘발하면, RDB 폴링 Worker 가 미처리 row 를 회수한다.

- 폴링 Worker 가 `@Scheduled` 진입이라 스레드에 원 Kafka 메시지의 traceparent 가 없는 문제 발생
- 그대로 처리하면 회복 작업이 원본 결제 흐름과 분리된 고아 (Orphan) 트레이스로 기록되어 사후 추적이 불가능

이를 해결하기 위해, 처음 데이터를 DB에 INSERT 할 때 W3C traceparent 문자열을 별도 컬럼 (`pg_inbox.stored_traceparent`)에 물리적으로 저장하는 방식을 사용한다.

```mermaid
flowchart LR
    Consumer["1. PaymentConfirmConsumer<br/>(traceparent 추출)"]:::consumer -->|String 반환| Insert["2. PgInboxPendingService<br/>(INSERT 시 함께 저장)"]:::service
    Insert --> Inbox[("3. DB: pg_inbox<br/>(stored_traceparent 컬럼)")]:::db
    Inbox -.->|크래시 발생 후 폴링| Poll["4. PgInboxPollingWorker<br/>(DB에서 traceparent 조회)"]:::worker
    Poll -->|restoreContext| Scope["5. 복원된 Context로<br/>자체 Span 생성 및 복구 처리"]:::worker
```


1. 소비 시점 추출: `PaymentConfirmConsumer` 가 메시지 소비 시점의 OTel Context 에서 W3C traceparent 문자열을 추출
2. RDB 보관: 신규 데이터를 `PENDING` 상태로 INSERT 할 때, 추출한 문자열을 DB 컬럼에 함께 저장
3. 회수 시 복원: 폴링 워커가 미처리 건을 회수할 때 DB에서 `stored_traceparent` 를 읽어와 OTel Context 를 캡처/복원
4. 자체 Span 생성: 복원된 부모를 바탕으로 워커가 자신의 작업 (Span)을 새로 열고 복구를 수행

---

## HTTP 어댑터 경계 — OpenFeign 자동 주입

OpenFeign 은 Spring Cloud auto-config 가`ObservationRegistry` 를 자동 wiring 하여 별도 설정 없이 traceparent 헤더가 다음 hop 으로 흘러간다.

|                          HTTP 클라이언트                           |                            traceparent 자동 주입                            |
|:------------------------------------------------------------------:|:---------------------------------------------------------------------------:|
|        OpenFeign (`ProductFeignClient` / `UserFeignClient`)        |                       자동 (Spring Cloud auto-config)                       |
| `RestClient` (pg-service `HttpOperatorImpl` — Toss / NicePay 호출) | 자동 (Spring Framework 6.1+ `RestClient.Builder` + Spring Boot auto-config) |
|                        Spring Cloud Gateway                        |                         자동 (WebFlux observation)                          |

---

## 트레이스 연속성 검증 스크립트

5 서비스 + Kafka 토픽 3종을 통과하는 결제 confirm 한 건의 traceId 가 모든 hop 로그에 등장하는지 자동 검증하는 스크립트를 운영하여 검증하고 있다.

- 모든 hop 에서 traceId 연속성 확인
- 한 곳이라도 traceId 누락 시 실패

---

## 관련 위키

- [event-driven-choreography](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스
- [outbox-pattern](outbox-pattern) — 트랜잭션과 발행을 한 RDB 로 묶는 발행 보장 메커니즘
- [message-delivery-and-dedupe](message-delivery-and-dedupe) — at-least-once + 멱등 소비 + DLQ

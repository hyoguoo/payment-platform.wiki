# 분산 트레이싱 — OTel + Kafka + 가상 스레드 컨텍스트 전파

> 🚧 **Phase 6 작업 중 — 일부 미반영**: 본 페이지 일부 결정 / 구현이 아직 코드와 정합 안 맞을 수 있다.

> 결제 confirm 한 건은 5개 서비스(gateway / payment / pg / product / user)와 Kafka 토픽 3종 위를 흐른다.
> 이 모든 hop 에서 같은 traceparent 가 메시지 / 로그 / 외부 호출에 동행해야 사고 재구성이 가능하다.
> 본 문서는 그 전파 경계와 끊기는 회귀를 막는 메커니즘을 다룬다.

<img alt="image" src="https://github.com/user-attachments/assets/0460199f-9af1-4f4b-a3bc-4e8c06146eb8" />

---

## 사전 지식 요약

|      용어      |                                        짧은 풀이                                         |
|:------------:|:------------------------------------------------------------------------------------:|
|     OTel     |                   OpenTelemetry — 관측성 표준 (트레이스 / 메트릭 / 로그 통합 SDK)                    |
| OTel Context |   OTel SDK 가 발급한 `ThreadLocal` 객체에 담긴 trace 식별자. 현재 스레드가 어느 trace 의 어느 span 안에 있는지   |
| traceparent  |             W3C Trace Context 표준 헤더 — `00-{traceId}-{spanId}-{flags}` 형식             |
|   traceId    |                               한 분산 요청 전체에 동행하는 고유 식별자                                |
|    spanId    |                                 한 hop 내부의 작업 단위 식별자                                  |
| Observation  |          Spring Framework 6 의 관측성 추상화 — Micrometer Tracing 이 OTel 로 export           |
|     MDC      | Mapped Diagnostic Context — SLF4J 가 발급한 `ThreadLocal` 객체에 담긴 로그 필드 map (`traceid` 등) |
|    LogFmt    |             `key=value` 형식 로그 직렬화 표준. 본 프로젝트는 traceid / spanid 가 자동 첨부됨              |
|  가상 스레드(VT)  |                  Java 21 의 경량 스레드. 본 프로젝트는 외부 IO 대기가 많은 Worker에 사용                   |
| ThreadLocal  |                  스레드마다 독립된 저장소. MDC / OTel Context 가 ThreadLocal 기반                  |

---

## 왜 분산 트레이싱이 필요한가

분산 트랜잭션의 사고 재구성은 traceId 로부터 시작한다.
한 결제 건이 다섯 서비스 + Kafka 토픽 3종 위를 흐를 때, 모든 로그에 같은 traceId 가 찍혀 있어야 사후 분석이 가능하다.

```
브라우저 -> gateway (traceparent 생성)
        -> payment-service (receive + Kafka producer 헤더 주입)
            -> kafka-topics: payment.commands.confirm / payment.events.confirmed / payment.events.stock-committed
                -> pg-service / product-service (consumer 헤더 -> MDC 복원)
                    -> 외부 PG / 내부 HTTP (traceparent 재주입)
                        -> user-service / 벤더 (헤더 수신)
```

---

## OTel + W3C Trace Context — 표준 채택

본 프로젝트는 W3C Trace Context 표준의 `traceparent` 헤더를 사용한다.
Spring Boot 의 Micrometer Tracing 모듈이 OTel SDK 로 트레이스를 export 한다.

|               컴포넌트               |                              역할                              |
|:--------------------------------:|:------------------------------------------------------------:|
| `micrometer-tracing-bridge-otel` |                Micrometer Tracing → OTel 어댑터                 |
|  `opentelemetry-exporter-otlp`   |                 OTel → Tempo (관측 백엔드) export                 |
|     Spring Boot Observation      | 자동 wiring 으로 servlet / WebClient / RestClient / Kafka 측정 활성화 |

각 서비스는 OTel exporter 로 traceparent 를 Tempo 에 전송한다.
LogFmt 로그는 Loki 에 적재되어 traceid 로 트레이스 ↔ 로그 교차 조회가 가능하다.

---

## traceId 가 머무는 두 ThreadLocal

한 traceId 가 코드와 로그 양쪽에 동시에 들어있어야 분산 트레이싱이 동작한다.
실행 중인 스레드 입장에서 보면 — 자기 `ThreadLocalMap` 안에 traceId 가 **두 군데 별개 entry 로** 보관된다.
새 가상 스레드를 띄우면 두 entry 모두 비어 있으므로, 두 컨텍스트를 작업 객체에 동봉해 함께 복원해야 traceId 가 끊기지 않는다.

```mermaid
flowchart LR
    subgraph Th1["Kafka consumer 스레드"]
        OT1["OTel Context entry<br/>traceparent: abc..."]
        MD1["MDC entry<br/>traceid: abc..."]
    end

    subgraph Th2["가상 스레드 Worker"]
        OT2["OTel Context entry<br/>비어있음 → 명시 복원"]
        MD2["MDC entry<br/>비어있음 → 명시 복원"]
    end

    Th1 -->|OutboxJob 에 두 컨텍스트 동봉<br/>Worker가 자기 스레드에 set 후 자동 원복| Th2
```

|    entry     |                      무엇을 담는가                      |                누가 사용하는가                |                  어디로 흘러가는가                  |
|:------------:|:-------------------------------------------------:|:--------------------------------------:|:-------------------------------------------:|
| OTel Context |   trace 식별자(traceId + spanId), span 계층, baggage   | OpenTelemetry SDK / Spring Observation | Kafka 헤더 / HTTP 헤더로 다음 hop 에 traceparent 주입 |
|     MDC      | 로그 직렬화에 첨부할 key-value map (`traceid`, `spanid` 등) |        SLF4J / Logback (LogFmt)        |      로그 라인에 traceid 필드로 직렬화 → Loki 적재       |

---

## 로그 측 — Promtail + Loki, 그리고 ThreadLocal 이 둘인 이유

위 표의 마지막 칸 "MDC → Loki 적재" 가 한 줄이지만, 그 사이에는 두 컴포넌트가 있다.

- **Promtail** — 각 컨테이너 stdout 을 따라다니며 `traceId:` 를 라벨로 뽑아 Loki 로 push 하는 **전송 에이전트**
- **Loki** — 받은 로그를 라벨로 인덱싱해 Grafana 에서 **보여주는 백엔드**

즉 MDC 의 traceid 는 stdout → Promtail → Loki 를 거쳐 Grafana 의 로그 화면에 도달한다.

### ThreadLocal 에 두 개 값을 관리 하는 이유

각 백엔드가 자기만 보는 ThreadLocal 이 따로 있기 때문이다.

|          백엔드 (화면)          |  보는 ThreadLocal  |                                                어떻게 읽는가                                                 |
|:--------------------------:|:----------------:|:------------------------------------------------------------------------------------------------------:|
|  **Loki** (Grafana Logs)   |     **MDC**      | LogFmt 가 MDC 의 traceid 를 stdout 라인에 찍고, Promtail 이 그 텍스트에서 정규식으로 추출해 Loki 라벨로 박는다. OTel Context 는 안 본다 |
| **Tempo** (Grafana Traces) | **OTel Context** |                   OTel SDK exporter 가 OTel Context 의 traceparent 를 그대로 OTLP 로 전송한다.                    |

한 쪽 ThreadLocal 만 챙기면 그 짝의 백엔드 화면만 traceid 가 차고, 다른 쪽 화면은 비어버려 같은 결제 한 건의 로그와 트레이스를 같은 traceid 로 묶을 수 없다.
이게 가상 스레드 / in-memory channel 경계에서 두 컨텍스트를 **함께** 캡처 / 복원해야 하는 이유다.

---

## 전파 경계 — 어디서 끊길 위험이 있는가

분산 트레이스는 스레드 경계 / 메시지 큐 / 외부 호출에서 끊긴다.
본 프로젝트의 끊김 위험 경계는 4종류이며, Spring / Boot 자동 wiring 으로 해결되는 경로와 명시 캡처·복원이 필요한 경로로 나뉜다.

```mermaid
flowchart LR
    classDef auto fill: #D5F5E3,stroke: #28B463,color: #000
    classDef explicit fill: #FEF5E7,stroke: #F39C12,color: #000

    subgraph Auto["자동 wiring (Spring / Boot)"]
        A1[Servlet 진입]:::auto
        A2[Kafka producer / consumer<br/>observation-enabled]:::auto
        A3[OpenFeign HTTP]:::auto
    end

    subgraph Manual["명시 캡처·복원 필요"]
        M1[가상 스레드<br/>ContextAwareVirtualThreadExecutors<br/>이중 래핑]:::explicit
        M2[in-memory channel pg-service<br/>OutboxJob 두 컨텍스트 동봉]:::explicit
    end

    A1 --> A2 --> M1
    M1 --> M2
    A2 --> A3
```

|          경계          |                          끊김 원인                           |                         본 프로젝트 대응                         |
|:--------------------:|:--------------------------------------------------------:|:---------------------------------------------------------:|
|      Servlet 진입      |                            없음                            |             Spring Boot Observation 자동 wiring             |
|       Kafka 경계       |  `KafkaTemplate` / `@KafkaListener` 가 observation 설정 누락  | `spring.kafka.template/listener.observation-enabled=true` |
|      가상 스레드 경계       | OTel Context / MDC 가 ThreadLocal 인데 VT 마다 새 ThreadLocal  |        `ContextAwareVirtualThreadExecutors` 이중 래핑         |
| In-memory channel 경계 |              offer 시점 스레드 ↔ take 시점 스레드 분리               |               `ContextSnapshot` 명시적 캡처 / 복원               |
|     HTTP 어댑터 경계      | Feign / WebClient / RestClient 가 ObservationRegistry 미주입 |     Spring Cloud auto-config 의 ObservationRegistry 상속     |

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

이 설정이 켜지면 다음과 같이 동작하게 된다.(기본 `ProducerFactory`에 적용)

- producer — `KafkaTemplate.send()` 가 현재 OTel Context 의 traceparent 를 메시지 헤더에 주입
- consumer — `@KafkaListener` 가 메시지 헤더의 traceparent 를 추출해 OTel Context 복원

단 자체 생성한 `ProducerFactory` 가 있다면 `ObservationRegistry` 를 명시적으로 wiring 해야 한다.(현 프로젝트 내 적용 완료)

---

## 가상 스레드 경계 — ContextAwareVirtualThreadExecutors

가장 큰 끊김 위험이 가상 스레드 경계다.
OTel Context 와 MDC 는 모두 ThreadLocal 기반이다.
새 가상 스레드를 띄우면 ThreadLocal 이 비어 있어 traceparent 가 사라진다.

본 프로젝트는 두 ThreadLocal 을 모두 캡처 / 복원하는 헬퍼를 제공한다.

```java
public final class ContextAwareVirtualThreadExecutors {

    public static ExecutorService newWrappedVirtualThreadExecutor() {
        // OTel Context + MDC 이중 래핑
        // 두 ThreadLocal 객체는 서로 다른 라이브러리 소유라 양쪽 적용이 필수
    }
}
```

### 프로젝트 내 이중 래핑이 적용된 곳

|                위치                 |                                       사용 목적                                        |
|:---------------------------------:|:----------------------------------------------------------------------------------:|
| `AsyncConfig.outboxRelayExecutor` | `@Async("outboxRelayExecutor")` 가 사용하는 VT executor — `OutboxImmediateEventHandler` |
|       `OutboxWorker` 병렬 처리        |                            폴링 폴백 Worker가 배치 처리 시 직접 사용                             |

ThreadLocal 두 곳을 모두 챙겨야 traceparent 가 끊기지 않는다.
한쪽만 챙기면 로그의 traceid 와 OTel 트레이스의 traceId 가 일치하지 않아 Loki ↔ Tempo 교차 조회가 깨진다.

### MDC 컨텍스트 전파 등록

`MdcContextPropagationConfig` 가 애플리케이션 시작 시점에 `ContextRegistry` 에 `Slf4jMdcThreadLocalAccessor` 를 등록한다.

#### 등록되는 객체의 의미

|              객체               |                                                               역할                                                               |
|:-----------------------------:|:------------------------------------------------------------------------------------------------------------------------------:|
|       `ContextRegistry`       |                 Micrometer Context Propagation 의 글로벌 레지스트리. "이 ThreadLocal 도 캡처/복원 대상에 포함시켜라" 라는 정보를 모아두는 카탈로그                 |
|     `ThreadLocalAccessor`     | 한 종류의 ThreadLocal 을 어떻게 읽고 쓸지 정의하는 어댑터 인터페이스. `getValue()` / `setValue()` / `restore()` 같은 메서드로 ThreadLocal 의 read/write 를 추상화 |
| `Slf4jMdcThreadLocalAccessor` |         SLF4J `MDC` 를 위한 `ThreadLocalAccessor` 구현체. `MDC.getCopyOfContextMap()` 으로 캡처하고 `MDC.setContextMap(map)` 으로 복원         |

#### 왜 이 등록이 필요한가

Micrometer 의 `ContextSnapshotFactory.captureAll()` 은 **등록된 `ThreadLocalAccessor` 만** 스냅샷에 포함시킨다.
OTel Context 같이 라이브러리 측이 자기 `ThreadLocalAccessor` 를 자동 등록하는 경우는 자동으로 따라가지만,
MDC 는 SLF4J 의 ThreadLocal 이라 Micrometer 가 기본적으로 알지 못한다.

이 등록 한 줄이 빠지면 `captureAll()` 결과에 MDC 가 포함되지 않는다.
Worker 스레드가 `setThreadLocals()` 로 복원해도 `traceid` / `spanid` 같은 로그 필드가 비어있는 상태로 시작한다.

- OTel Context 는 별도로 등록되어 있어 정상 전파 → Tempo 트레이스에는 traceparent 가 정확히 동행
- MDC 는 비어있음 → Loki 로그에는 `traceid` 필드 공백
- 두 시스템 교차 조회 깨짐 (한 trace 에 속한 로그를 traceId 로 모을 수 없음)

이 등록 한 줄이 Loki ↔ Tempo 1:1 매칭의 핵심이다.

---

## In-memory channel 경계 — 명시적 캡처 / 복원

trace 식별자는 현재 스레드의 ThreadLocal 에 살아 있어, 처리가 다른 스레드로 넘어가면 자동으로 따라가지 않는다.
pg-service 의 outbox 즉시 발행이 이 상황으로, Kafka consumer 스레드가 in-memory channel 에 작업을 넣으면 별도 VT Worker가 꺼내 발행하는 구조다.

Worker는 빈 ThreadLocal 로 시작하므로 그대로 발행하면 새 traceId 가 부여되어 `payment.events.confirmed` 가 원래 결제 흐름과 분리된 trace 로 찍힌다.

### 해법 — 컨텍스트를 작업 객체에 동봉

```mermaid
flowchart LR
    Consumer[Kafka consumer 스레드<br/>traceparent 보유] -->|offer 시점 캡처| Channel[PgOutboxChannel<br/>OutboxJob = outboxId + 컨텍스트 2개]
    Channel -->|take 시점 복원| Worker[PgOutboxImmediateWorker<br/>VT Worker]
    Worker -->|복원된 traceparent 로| Pub[Kafka producer]
```

스레드 경계를 넘기려면 컨텍스트를 데이터로 만들어 작업과 함께 들고 가야 한다.

### 왜 컨텍스트가 두 개인가

`OTel Context` 와 `ContextSnapshot(MDC)` 은 다른 시스템이 관리하는 별개의 ThreadLocal 이라, 한쪽만 복원하면 다른 한쪽은 비는 현상이 발생한다.

|      컨텍스트       |          무엇이           |        누가 읽는가         |
|:---------------:|:----------------------:|:---------------------:|
|  OTel Context   |   `traceparent` 식별자    | Tempo 트레이스 / Kafka 헤더 |
| ContextSnapshot | MDC `traceid`/`spanid` |      Loki 로그 출력       |

한쪽만 챙기면 Tempo 트레이스와 Loki 로그가 서로 다른 traceId 로 찍혀 같은 요청을 한 묶음으로 추적할 수 없게 된다.

---

## HTTP 어댑터 경계 — OpenFeign 자동 주입

OpenFeign 은 Spring Cloud auto-config 가`ObservationRegistry` 를 자동 wiring 한다.
별도 설정 없이 traceparent 헤더가 다음 hop 으로 흘러간다.

|                            HTTP 클라이언트                            |                             traceparent 자동 주입                             |
|:----------------------------------------------------------------:|:-------------------------------------------------------------------------:|
|       OpenFeign (`ProductFeignClient` / `UserFeignClient`)       |                       자동 (Spring Cloud auto-config)                       |
| `RestClient` (pg-service `HttpOperatorImpl` — Toss / NicePay 호출) | 자동 (Spring Framework 6.1+ `RestClient.Builder` + Spring Boot auto-config) |
|                       Spring Cloud Gateway                       |                         자동 (WebFlux observation)                          |

현재 상태에서 HTTP hop 끊김 위험은 거의 없다.

---

## MDC + LogFmt — 로그에 traceid / spanid 자동 첨부

OTel 트레이스가 활성이면 `traceid` / `spanid` 가 MDC 에 자동 채워진다.
LogFmt 포맷이 이를 모든 로그 라인에 자동 첨부한다.

```
ts=2026-04-27T11:23:45.123Z level=INFO logger=...PaymentConfirmController traceid=a3b4...c8d9 spanid=f1e2...4567 msg="confirm received" orderId=ORDER-... amount=10000
```

이 traceid 로 Loki 에 grep 하면 5개 서비스 모든 로그를 한 trace 단위로 모아볼 수 있다.
같은 traceid 로 Tempo 에서 트레이스 다이어그램도 조회 가능하여 Loki ↔ Tempo 1:1 매칭가능하다.

---

## 트레이스 연속성 검증 스크립트

전파가 한 곳에서 끊기면 사후 분석이 불가능해진다.
본 프로젝트는 5 서비스 + Kafka 토픽 3종을 통과하는 결제 confirm 한 건의 traceid 가 모든 hop 로그에 등장하는지 자동 검증하는 스크립트를 운영한다.

```bash
./scripts/smoke/trace-continuity-check.sh
```

- 0 — 모든 hop 에서 traceid 연속성 확인
- 1 — 한 곳이라도 traceid 누락. FAIL 라인이 누락된 hop 을 가리킴

상세 가이드는 `docs/smoke/trace-continuity-check.md` 를 참조한다.

### 흔한 끊김 케이스와 해결

|           누락 위치           |                        원인 후보                        |                                     해결                                      |
|:-------------------------:|:---------------------------------------------------:|:---------------------------------------------------------------------------:|
| Kafka producer → consumer |  자체 `ProducerFactory` 가 `ObservationRegistry` 미주입   | `KafkaProducerConfig` 의 ProducerFactory 빈에 `ObservationRegistry` 명시 wiring  |
|     Consumer → 다음 hop     |            `@KafkaListener` 측 MDC 복원 누락             |                       `observation-enabled: true` 확인                        |
|         가상 스레드 경계         | `Executors.newVirtualThreadPerTaskExecutor()` 직접 사용 | `ContextAwareVirtualThreadExecutors.newWrappedVirtualThreadExecutor()` 로 교체 |
|       HTTP 어댑터 hop        |         별도 `RestTemplate.Builder` 등을 직접 생성          |                Spring Boot auto-config 의 builder 를 그대로 주입 받기                |

---

## 관련 위키

본 문서는 트레이스 전파 메커니즘을 다룬다.
메시지 흐름 자체와 발행 / 소비 보장은 별도 문서를 참조한다.

- [event-driven-choreography](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스
- [outbox-pattern](outbox-pattern) — 트랜잭션과 발행을 한 RDB 로 묶는 발행 보장 메커니즘
- [message-delivery-and-dedupe](message-delivery-and-dedupe) — at-least-once + 멱등 소비 + DLQ

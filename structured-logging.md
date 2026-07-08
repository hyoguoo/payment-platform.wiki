# 구조화된 로깅 — 결제 흐름 추적 가능한 로그 설계

> Phase 3 · 운영 가시성 및 안정성

> ⚠️ Phase 3 시점 — 이후 변경  
> `LogFmt` 패턴 자체는 유지되며, 분산 트레이스 + 로그 교차 조회 (Tempo ↔ Loki) 메커니즘은 [trace-propagation](trace-propagation) 참고

---

## 배경

결제 흐름의 구현은 여러 서비스와 비동기 처리 단계를 포함하며, 기존 자유 형식 로그는 이슈 발생 시 다음과 같은 문제가 있었다.

- 주문 흐름을 추적하려면 여러 로그를 수동으로 조합해야 함
- 민감 정보 (카드번호, 개인정보)가 로그에 그대로 남을 수 있음

이 문제를 해결하기 위해 다음 네 가지를 도입했다.

- `LogFmt` 유틸리티 클래스로 로그 포맷을 통일
- `@PublishDomainEvent` AOP 기반 도메인 이벤트 발행과 이력 기록
- `MaskingPatternLayout`으로 민감 정보를 자동 마스킹
- `TraceIdFilter`로 요청 단위 추적 ID를 전파

---

## 로깅 파이프라인 전체 흐름 - 결제 상태 변경 예시

결제 상태 변경이 발생하면, AOP가 도메인 이벤트를 발행하고 Spring `@TransactionalEventListener`가 이를 수신하여 이력 테이블에 기록한다.

```mermaid
flowchart TD
    classDef usecase fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef aop fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef event fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef infra fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    classDef store fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    A["PaymentCommandUseCase\n(상태 변경 메서드)"]:::usecase
    B["@PublishDomainEvent AOP\nDomainEventLoggingAspect"]:::aop
    C["PaymentEventPublisher\n(Spring ApplicationEventPublisher)"]:::event
    D["PaymentHistoryEventListener\n@TransactionalEventListener\nBEFORE_COMMIT"]:::event
    E["PaymentHistoryUseCase\n(PaymentHistory 저장)"]:::usecase
    F["payment_history 테이블"]:::store
    G["LogFmt 구조화 로그 출력\n(각 UseCase/Service 내부)"]:::infra
    H["Logback\nLogstashTcpSocketAppender"]:::infra
    I["Elasticsearch + Kibana"]:::infra
    A --> B
    B -->|" 원래 메서드 실행 후\n이벤트 발행 "| C
    C -->|" PaymentStatusChangedEvent\nPaymentCreatedEvent\nPaymentRetryAttemptedEvent "| D
    D --> E --> F
    A -->|" 구조화 로그 기록 "| G
    G --> H --> I
```

---

## @PublishDomainEvent — AOP 기반 도메인 이벤트 발행

### 동작 원리

`@PublishDomainEvent`는 메서드 레벨 애노테이션 (`core.common.aspect.annotation.PublishDomainEvent`)으로, `action` 속성으로 이벤트 종류를 지정한다.

1. Before: 메서드 인자에서 `PaymentEvent`를 찾아 변경 전 상태 (`beforeStatus`)를 캡처
2. Proceed: 원래 메서드 실행 (상태 변경 + DB 저장)
3. After: 반환값이 `PaymentEvent`이면 `action`에 따라 적절한 이벤트를 `PaymentEventPublisher`로 발행

### action별 이벤트 매핑

|   action    |         발행 이벤트         |                            사용 위치                            |
|:-----------:|:---------------------------:|:---------------------------------------------------------------:|
| `"created"` |    `PaymentCreatedEvent`    |         신규 결제 이벤트 생성 (`PaymentCreateUseCase`)          |
| `"changed"` | `PaymentStatusChangedEvent` | 결제 상태 변경 (`PaymentCommandUseCase`의 5개 상태 변경 메서드) |

### @Reason 파라미터 애노테이션

`@Reason`(`core.common.aspect.annotation.Reason`)은 메서드 파라미터에 부착하여 상태 변경 사유를 이벤트에 전달한다.

```java
// PaymentCommandUseCase
@PublishDomainEvent(action = "changed")
public PaymentEvent markPaymentAsFail(PaymentEvent paymentEvent, @Reason String failureReason) { ...}

@PublishDomainEvent(action = "changed")
public PaymentEvent markPaymentAsQuarantined(PaymentEvent paymentEvent, @Reason String reason) { ...}
```

`DomainEventLoggingAspect`가 리플렉션으로 `@Reason`이 달린 `String` 파라미터를 찾아 `reason` 필드로 사용한다.

---

## TraceId 전파

### TraceIdFilter

`TraceIdFilter`(`core.common.filter.TraceIdFilter`)는 `OncePerRequestFilter`를 상속하며, 모든 HTTP 요청에 대해 추적 ID를 생성/전파한다.

1. 요청 헤더에 `traceId`가 있으면 해당 값을 사용
2. 없으면 `UUIDProvider`가 짧은 UUID를 새로 발급
3. SLF4J MDC에 `traceId` 키로 저장 (`MDC.put`)
4. 요청 처리 완료 후 MDC에서 제거 (`MDC.remove`)

### logback-spring.xml의 traceId 출력

```
%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] [traceId:%X{traceId:-N/A}] %-5level %logger{36} - %msg%n
```

이 패턴을 통해 하나의 결제 요청에 속한 모든 로그를 `traceId`로 검색할 수 있다.

```
2026-04-01 10:23:45.123 [http-nio-8080-exec-1] [traceId:abc123] INFO  PaymentCheckoutServiceImpl - [PAYMENT] | PAYMENT_CHECKOUT_START | userId=42
2026-04-01 10:23:45.456 [http-nio-8080-exec-1] [traceId:abc123] INFO  PaymentCommandUseCase - [PAYMENT] | PAYMENT_CONFIRM_SUCCESS | orderId=ORDER-001
```

---

## 민감 정보 마스킹

### 동작 방식

1. `logback-spring.xml`에서 `<layout>` 태그로 `MaskingPatternLayout`을 지정하고 `<maskPattern>` 요소로 정규식 패턴을 등록
2. `addMaskPattern()` 호출 시 모든 패턴을 `|`로 합쳐 하나의 `Pattern.MULTILINE` 정규식으로 컴파일
3. `doLayout()` 오버라이드에서 `super.doLayout()` 결과에 마스킹 적용
4. 캡처 그룹에 해당하는 문자를 `*`로 치환

```
원본: cardNumber=1234-5678-9012-3456
마스킹 후: cardNumber=1234-****-****-3456
```

---

## 관련 위키

- [결제 이력 추적 및 핵심 지표 모니터링](metrics) — Prometheus 지표 수집, Grafana 대시보드
- [결제 상태 관리](state-management) — PaymentEvent 8상태 머신 + EOS 컨슈머 모델

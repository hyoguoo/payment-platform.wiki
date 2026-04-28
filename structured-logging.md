# 구조화된 로깅 — 결제 흐름 추적 가능한 로그 설계

> Phase 3 · 운영 가시성 및 안정성

> ⚠️ **Phase 3 시점 — 이후 진화함**: LogFmt 패턴 자체는 유지되며, MSA 분리 후 5 서비스 공통 LogFmt + traceid / spanid 필드 자동 첨부로 확장됐다. 분산 트레이스 + 로그 교차 조회 (Tempo ↔ Loki) 메커니즘은 [trace-propagation](trace-propagation) 참고.

---

## 배경

결제 플로우는 여러 서비스와 비동기 처리 단계를 거친다.
기존 자유 형식 로그는 이슈 발생 시 다음 문제가 있었다:

- 특정 주문의 흐름을 추적하려면 여러 로그를 수동으로 이어 붙여야 함
- `System.out.println` 수준의 로그는 Kibana/Elasticsearch에서 검색/집계 불가
- 민감 정보(카드번호, 개인정보)가 로그에 그대로 남을 수 있음
- 비동기 처리 중 성능 저하가 발생하면 원인 파악이 어려움

이 문제를 해결하기 위해 다음 네 가지를 함께 설계했다.

- `LogFmt` 유틸리티 클래스를 통한 구조화된 로그 포맷 통일
- `@PublishDomainEvent` AOP 기반 도메인 이벤트 발행과 이력 기록
- `MaskingPatternLayout`을 통한 민감 정보 자동 마스킹
- `TraceIdFilter`를 통한 요청 단위 추적 ID 전파

---

## 로깅 파이프라인 전체 흐름

결제 상태 변경이 발생하면, AOP가 도메인 이벤트를 발행하고 Spring `@TransactionalEventListener`가 이를 수신하여 이력 테이블에 기록한다.
동시에 `LogFmt`를 통해 구조화된 로그가 출력되고, Logstash를 경유하여 Elasticsearch에 인덱싱된다.

```mermaid
flowchart TD
    classDef usecase fill: #EBF5FB, color: #21618C, stroke: #3498DB
    classDef aop fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef event fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef infra fill: #F5F5F5, color: #616161, stroke: #9E9E9E
    classDef store fill: #FADBD8, color: #7B241C, stroke: #E74C3C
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
    B -->|" proceed() 후\n이벤트 발행 "| C
    C -->|" PaymentStatusChangedEvent\nPaymentCreatedEvent\nPaymentRetryAttemptedEvent "| D
    D --> E --> F
    A -->|" LogFmt.info() "| G
    G --> H --> I
```

---

## LogFmt — 구조화된 로그 포맷터

### 클래스 구조

`LogFmt`(`core.common.log.LogFmt`)는 `@NoArgsConstructor(access = AccessLevel.PRIVATE)`로 인스턴스화를 방지한 유틸리티 클래스다. SLF4J
`Logger`를 직접 호출하는 대신 이 클래스의 정적 메서드를 사용하여 로그 포맷을 통일한다.

### 출력 포맷

```
[{LogDomain}] | {EventType} | {message}
```

예시:

```
[PAYMENT] | PAYMENT_CHECKOUT_START | userId=123
[PAYMENT] | PAYMENT_CONFIRM_SUCCESS | orderId=ORDER-001
[PAYMENT_GATEWAY] | PAYMENT_GATEWAY_CONFIRM_FAIL | code=E03005
```

### 로그 레벨별 메서드

| 메서드            | 용도                      | 예시                           |
|----------------|-------------------------|------------------------------|
| `LogFmt.info`  | 정상 비즈니스 흐름              | 체크아웃 시작/종료, 승인 성공            |
| `LogFmt.warn`  | 복구 가능한 예외, 예상치 못한 처리 상태 | ExceptionHandler에서 도메인 예외 로깅 |
| `LogFmt.error` | 인프라 장애, 치명적 오류          | Kafka 발행 실패, 복구 사이클 예외       |

모든 메서드는 두 가지 오버로드를 제공한다.

- **메시지 없음**: `LogFmt.info(log, LogDomain.PAYMENT, EventType.PAYMENT_CHECKOUT_END)`
- **Supplier 메시지**:
  `LogFmt.info(log, LogDomain.PAYMENT, EventType.PAYMENT_CHECKOUT_START, () -> String.format("userId=%s", userId))`

메시지를 `Supplier<String>`으로 받아 해당 로그 레벨이 비활성화된 경우 문자열 생성 비용을 회피한다.
`logger.isInfoEnabled()` 등의 가드 조건을 내부에서 처리하므로 호출부에서 별도 체크가 불필요하다.

### LogDomain 열거형

도메인 경계를 구분하는 열거형(`core.common.log.LogDomain`)이다.

| 값                 | 대상                  |
|-------------------|---------------------|
| `GLOBAL`          | 공통/전역 이벤트           |
| `PAYMENT`         | 결제 도메인 (체크아웃, 승인 등) |
| `PAYMENT_GATEWAY` | PG 연동 계층            |
| `USER`            | 사용자 도메인             |
| `PRODUCT`         | 상품/재고 도메인           |

### EventType 열거형

이벤트 종류를 나타내는 열거형(`core.common.log.EventType`)이다. 60개 이상의 항목이 있으며, 주요 항목은 다음과 같다.

| 카테고리   | EventType 예시                                                         |
|--------|----------------------------------------------------------------------|
| 체크아웃   | `PAYMENT_CHECKOUT_START`, `PAYMENT_CHECKOUT_END`                     |
| 승인     | `PAYMENT_CONFIRM_START`, `PAYMENT_CONFIRM_SUCCESS`                   |
| 상태 변경  | `PAYMENT_STATUS_TO_DONE`, `PAYMENT_STATUS_TO_FAIL`                   |
| PG 연동  | `PAYMENT_GATEWAY_CONFIRM_REQUEST`, `PAYMENT_GATEWAY_CONFIRM_SUCCESS` |
| 복구 사이클 | `PAYMENT_RECOVERY_START`, `PAYMENT_RECOVERY_SUCCESS_COMPLETION`      |
| 만료     | `PAYMENT_EXPIRATION_START`, `PAYMENT_EXPIRED`                        |
| 인프라    | `KAFKA_PUBLISH_FAIL`, `APP_STARTUP`                                  |
| 재고     | `STOCK_DECREASE_SUCCESS`, `STOCK_INCREASE_REQUEST`                   |
| 예외     | `EXCEPTION`                                                          |

---

## @PublishDomainEvent — AOP 기반 도메인 이벤트 발행

### 동작 원리

`@PublishDomainEvent`는 메서드 레벨 애노테이션(`core.common.aspect.annotation.PublishDomainEvent`)으로, `action` 속성을 통해 이벤트 종류를 지정한다.
`DomainEventLoggingAspect`가 `@Around` 어드바이스로 이를 가로채 다음 순서로 처리한다.

1. **Before**: 메서드 인자에서 `PaymentEvent`를 찾아 변경 전 상태(`beforeStatus`)를 캡처
2. **Proceed**: 원래 메서드 실행 (상태 변경 + DB 저장)
3. **After**: 반환값이 `PaymentEvent`이면 `action`에 따라 적절한 이벤트를 `PaymentEventPublisher`를 통해 발행

### action별 이벤트 매핑

| action      | 발행 이벤트                       | 사용 위치                                          |
|-------------|------------------------------|------------------------------------------------|
| `"created"` | `PaymentCreatedEvent`        | `PaymentCreateUseCase.createNewPaymentEvent()` |
| `"changed"` | `PaymentStatusChangedEvent`  | `PaymentCommandUseCase`의 6개 상태 변경 메서드          |
| `"retry"`   | `PaymentRetryAttemptedEvent` | 재시도 시                                          |

### @Reason 파라미터 애노테이션

`@Reason`(`core.common.aspect.annotation.Reason`)은 메서드 파라미터에 부착하여 상태 변경 사유를 이벤트에 전달한다.
`DomainEventLoggingAspect`가 리플렉션으로 `@Reason`이 달린 `String` 파라미터를 찾아 `reason` 필드로 사용한다.

```java
// PaymentCommandUseCase
@PublishDomainEvent(action = "changed")
public PaymentEvent markPaymentAsFail(PaymentEvent paymentEvent, @Reason String failureReason) { ...}

@PublishDomainEvent(action = "changed")
public PaymentEvent markPaymentAsQuarantined(PaymentEvent paymentEvent, @Reason String reason) { ...}
```

`@Reason`이 없는 메서드에서는 기본 사유(`"Payment is in progress successfully."`)가 자동 적용된다.

---

## 도메인 이벤트 이력 기록

### 이벤트 계층 구조

```mermaid
classDiagram
    class PaymentHistoryEvent {
        <<abstract>>
        +Long paymentEventId
        +String orderId
        +PaymentEventStatus previousStatus
        +PaymentEventStatus currentStatus
        +String reason
        +LocalDateTime occurredAt
        +getEventType()* PaymentHistoryEventType
    }
    class PaymentCreatedEvent {
        +getEventType() PAYMENT_CREATED
    }
    class PaymentStatusChangedEvent {
        +getEventType() STATUS_CHANGE
    }
    class PaymentRetryAttemptedEvent {
        +getEventType() RETRY_ATTEMPT
    }
    class PaymentHistoryEventType {
        <<enum>>
        PAYMENT_CREATED
        STATUS_CHANGE
        RETRY_ATTEMPT
    }
    class PaymentHistory {
        +Long id
        +Long paymentEventId
        +String orderId
        +PaymentEventStatus previousStatus
        +PaymentEventStatus currentStatus
        +String reason
        +LocalDateTime changeStatusAt
        +from(PaymentHistoryEvent) PaymentHistory
    }

    PaymentHistoryEvent <|-- PaymentCreatedEvent
    PaymentHistoryEvent <|-- PaymentStatusChangedEvent
    PaymentHistoryEvent <|-- PaymentRetryAttemptedEvent
    PaymentHistoryEvent ..> PaymentHistoryEventType
    PaymentHistory ..> PaymentHistoryEvent: from()
```

### 이벤트 리스너와 영속화

`PaymentHistoryEventListener`는 `@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)`로 등록된다.
즉, 상태 변경과 같은 트랜잭션 내에서 이력이 함께 저장되며, 트랜잭션이 롤백되면 이력도 함께 롤백된다.

| 구성 요소                         | 역할                                            |
|-------------------------------|-----------------------------------------------|
| `PaymentHistoryEventListener` | `@TransactionalEventListener` 수신, 최우선 순위 실행   |
| `PaymentHistoryServiceImpl`   | 이벤트를 받아 `PaymentHistoryUseCase`에 위임           |
| `PaymentHistoryUseCase`       | `PaymentHistory.from(event)`으로 도메인 객체 생성 후 저장 |
| `PaymentHistory`              | 상태 전환 이력 도메인 엔티티                              |

---

## TraceId 전파

### TraceIdFilter

`TraceIdFilter`(`core.common.filter.TraceIdFilter`)는 `OncePerRequestFilter`를 상속하며, 모든 HTTP 요청에 대해 추적 ID를 생성/전파한다.

1. 요청 헤더에 `traceId`가 있으면 해당 값을 사용
2. 없으면 `UUIDProvider.generateShortUUID()`로 새로 생성
3. `MDC.put("traceId", traceId)`로 SLF4J MDC에 저장
4. 요청 처리 완료 후 `MDC.remove("traceId")`로 정리

### logback-spring.xml의 traceId 출력

```
%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] [traceId:%X{traceId:-N/A}] %-5level %logger{36} - %msg%n
```

MDC에 `traceId`가 없으면 `N/A`로 대체된다. 이 패턴 덕분에 하나의 결제 요청에 속한 모든 로그를 `traceId`로 검색할 수 있다.

출력 예시:

```
2026-04-01 10:23:45.123 [http-nio-8080-exec-1] [traceId:abc123] INFO  PaymentCheckoutServiceImpl - [PAYMENT] | PAYMENT_CHECKOUT_START | userId=42
2026-04-01 10:23:45.456 [http-nio-8080-exec-1] [traceId:abc123] INFO  PaymentCommandUseCase - [PAYMENT] | PAYMENT_CONFIRM_SUCCESS | orderId=ORDER-001
```

---

## 민감 정보 마스킹

### MaskingPatternLayout

`MaskingPatternLayout`(`core.common.log.MaskingPatternLayout`)은 Logback의 `PatternLayout`을 상속하여,
로그 메시지가 출력되기 전에 정규식 기반 마스킹을 적용한다.

### 동작 방식

1. `logback-spring.xml`에서 `<layout>` 태그로 `MaskingPatternLayout`을 지정하고 `<maskPattern>` 요소로 정규식 패턴을 등록
2. `addMaskPattern()` 호출 시 모든 패턴을 `|`로 합쳐 하나의 `Pattern.MULTILINE` 정규식으로 컴파일
3. `doLayout()` 오버라이드에서 `super.doLayout()` 결과에 마스킹 적용
4. 캡처 그룹에 해당하는 문자를 `*`로 치환

### 마스킹 예시

```
원본: cardNumber=1234-5678-9012-3456
마스킹 후: cardNumber=1234-****-****-3456
```

마스킹 대상 패턴은 XML 설정으로 관리되므로 코드 변경 없이 패턴을 추가/제거할 수 있다. 정규식의 캡처 그룹(`()`)으로 지정된 부분만 마스킹 대상이 되어,
디버깅에 필요한 앞자리는 유지하면서 민감한 뒷자리만 가리는 구성이 가능하다.

---

## Logstash 연동 (docker 프로파일)

### LogstashTcpSocketAppender

`docker` 프로파일에서는 `LogstashTcpSocketAppender`를 통해 로그를 Logstash로 전송한다.

| 설정 항목               | 값                            | 의미                         |
|---------------------|------------------------------|----------------------------|
| `destination`       | `logstash:5050`              | Logstash TCP 수신 주소         |
| `encoder`           | `LogstashEncoder`            | JSON 포맷으로 인코딩              |
| `customFields`      | `application`, `environment` | 모든 로그에 고정 필드 추가            |
| `includeMdc`        | `true`                       | MDC 전체(traceId 등) JSON에 포함 |
| `keepAliveDuration` | `5 minutes`                  | TCP 연결 유지 주기               |
| `reconnectionDelay` | `10 seconds`                 | 연결 끊김 시 재연결 대기             |

`includeMdc`가 `true`이므로 `TraceIdFilter`에서 설정한 `traceId`가 JSON 필드로 자동 포함된다. Elasticsearch에서 `traceId` 필드로 직접 검색/필터링이
가능하다.

### 프로파일별 로거 구성

| 프로파일      | Appender           | 애플리케이션 로그 레벨 | Hibernate SQL |
|-----------|--------------------|--------------|---------------|
| `default` | CONSOLE            | INFO         | -             |
| `test`    | CONSOLE            | DEBUG        | DEBUG         |
| `docker`  | CONSOLE + LOGSTASH | INFO         | WARN          |

---

## 운영 연동

ELK 스택(Elasticsearch + Logstash + Kibana)과 연동하여 구조화된 로그를 인덱싱/시각화한다.

![Kibana 로그 대시보드](https://github.com/user-attachments/assets/92aee152-fa7a-4570-b1d7-ad3191e9a121)

---

## 설계 결정 요약

| 결정                                           | 근거                                                                              |
|----------------------------------------------|---------------------------------------------------------------------------------|
| `LogFmt` 유틸리티 클래스 도입 (`log.info()` 직접 호출 금지) | 포맷을 한 곳에서 통일하여 Kibana 검색/집계 일관성 확보, `LogDomain`+`EventType` 조합으로 필터링 용이         |
| 메시지를 `Supplier<String>`으로 전달                 | 로그 레벨 비활성화 시 문자열 생성 비용 회피 (lazy evaluation)                                     |
| `@PublishDomainEvent` AOP 기반 이벤트 발행          | 비즈니스 로직과 이력 기록/로깅 관심사 분리, UseCase 메서드에 애노테이션만 추가하면 이벤트 발행 자동화                   |
| `@TransactionalEventListener(BEFORE_COMMIT)` | 상태 변경과 이력 기록의 원자성 보장, 트랜잭션 롤백 시 이력도 함께 롤백                                       |
| `@Reason` 파라미터 애노테이션                         | 메서드 시그니처에 사유를 명시적으로 표현, AOP가 리플렉션으로 자동 추출하여 이벤트에 전달                             |
| `TraceIdFilter` + MDC 전파                     | 요청 단위 추적 ID를 별도 코딩 없이 모든 로그에 자동 포함, 외부에서 전달된 traceId도 수용하여 서비스 간 추적 연결          |
| `MaskingPatternLayout` 정규식 기반 마스킹            | 로그 출력 직전 단계에서 일괄 마스킹하여 개별 로깅 코드마다 마스킹 로직을 넣을 필요 없음, XML 설정으로 패턴 관리              |
| `LogstashEncoder` + `includeMdc=true`        | JSON 포맷으로 Elasticsearch 인덱싱 최적화, MDC 필드(traceId)를 별도 JSON 필드로 분리하여 Kibana 검색 용이 |
| 프로파일별 로그 레벨 분리                               | 운영 환경에서는 불필요한 SQL 로그를 WARN으로 억제하여 노이즈 감소, 테스트 환경에서는 DEBUG로 상세 로그 확보             |

---

## 관련 위키

- [결제 이력 추적 및 핵심 지표 모니터링](metrics) — Prometheus 지표 수집, Grafana 대시보드
- [결제 상태 관리](state-management) — PaymentEvent 상태 머신, 복구 사이클 설계

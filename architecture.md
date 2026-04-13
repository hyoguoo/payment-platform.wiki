# 프로젝트 아키텍처 — 헥사고날 레이어 규칙과 도메인 경계

> 헥사고날 아키텍처(포트/어댑터) 기반 도메인 분리 설계

---

![architecture](https://github.com/user-attachments/assets/26cb69e5-6c89-479e-8181-4dd6a13c5eb5)

---

## 배경

결제 플랫폼은 도메인 로직을 외부 인프라(DB, PG사 API, 캐시)로부터 격리하기 위해 헥사고날 아키텍처를 채택했다.
각 도메인은 독립적인 레이어 스택을 가지며, 도메인 간 통신은 Internal Receiver 패턴을 통해 "공개된 인터페이스"만으로 이루어진다.

---

## 도메인 구성

```
com.hyoguoo.paymentplatform
├── core              # 공통 인프라 (채널, 로깅, 메트릭, 설정)
├── payment           # 결제 도메인 (핵심 — 승인, 복구, 상태 관리)
├── paymentgateway    # PG 연동 도메인 (API 호출, 응답 매핑)
├── product           # 상품 도메인 (상품 조회, 재고 관리)
├── user              # 사용자 도메인 (사용자 조회)
└── coupon            # 쿠폰 도메인 (쿠폰 적용/검증)
```

### 도메인별 역할과 경계

| 도메인              | 역할                                                              | 외부 의존                                                |
|------------------|-----------------------------------------------------------------|------------------------------------------------------|
| `payment`        | 결제 생명주기 전체 — checkout, confirm, 복구, 취소, 만료                      | product, user, paymentgateway (Internal Receiver 경유) |
| `paymentgateway` | PG사 API 호출을 추상화 — 승인, 취소, 상태 조회                                 | PG사 HTTP API                                         |
| `product`        | 상품 정보 제공, 재고 차감/복원                                              | DB                                                   |
| `user`           | 사용자 정보 제공 (결제자 검증)                                              | DB                                                   |
| `coupon`         | 쿠폰 적용 및 검증                                                      | DB                                                   |
| `core`           | 횡단 관심사 — `PaymentConfirmChannel`, LogFmt 로깅, Micrometer 메트릭, 설정 | 없음 (유틸리티)                                            |

---

## 레이어 구조 (도메인 공통)

각 도메인은 4개 레이어로 구성된다.

```
<domain>/
├── domain          # 핵심 비즈니스 엔티티, 상태 전환 규칙
├── application     # 유즈케이스, 포트 인터페이스, 서비스 구현
├── infrastructure  # DB 연동, 외부 API 어댑터, 구현체
└── presentation    # 컨트롤러, 내부 수신자(Internal Receiver)
```

### 레이어 의존 규칙

레이어 간 허용/금지 의존 방향을 명시한다.

| 호출 레이어 (from)    | 대상 레이어 (to)        | 허용 여부 | 비고                       |
|------------------|--------------------|-------|--------------------------|
| `presentation`   | `application` (포트) | 허용    | 인바운드 포트 인터페이스를 통해 접근     |
| `presentation`   | `domain`           | 금지    | 반드시 application 포트를 경유   |
| `presentation`   | `infrastructure`   | 금지    | 직접 참조 불가                 |
| `application`    | `domain`           | 허용    | 도메인 엔티티/값 객체 직접 사용       |
| `application`    | `infrastructure`   | 금지    | 포트 인터페이스만 정의, 구현체를 모름    |
| `application`    | `presentation`     | 금지    | 역방향 참조 불가                |
| `infrastructure` | `application` (포트) | 허용    | 아웃바운드 포트 구현체 제공          |
| `infrastructure` | `domain`           | 허용    | 엔티티 매핑 시 도메인 객체 참조       |
| `infrastructure` | `presentation`     | 금지    | 같은 계층이지만 직접 참조 불가        |
| `domain`         | 어디든                | 금지    | 순수 비즈니스 로직, Spring 의존 없음 |

### 의존 방향 다이어그램

```mermaid
flowchart TB
    classDef domainLayer fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef appLayer fill: #D6EAF8, color: #1B4F72, stroke: #2E86C1
    classDef infraLayer fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef presLayer fill: #F3E5F5, color: #4A148C, stroke: #7B1FA2
    classDef springLayer fill: #F5F5F5, color: #616161, stroke: #9E9E9E
    PRES["presentation\nController / InternalReceiver"]:::presLayer
    APP["application\n유즈케이스 / 포트 인터페이스"]:::appLayer
    DOMAIN["domain\n엔티티 / 값 객체 / 상태 전환"]:::domainLayer
    INFRA["infrastructure\nJPA / 외부 API / 캐시"]:::infraLayer
    SPRING["Spring IoC Container"]:::springLayer
    PRES -->|" 인바운드 포트 호출 "| APP
    APP -->|" 도메인 객체 사용 "| DOMAIN
    INFRA -->|" 아웃바운드 포트 구현 "| APP
    SPRING -.->|" 포트 ↔ 구현체 주입 "| INFRA
    SPRING -.->|" 포트 ↔ 구현체 주입 "| APP
```

`application`은 `infrastructure`를 모른다. 포트 인터페이스만 정의하고, 스프링 IoC 컨테이너가 구현체(`infrastructure`)를 주입한다.

---

## 도메인 간 협력 — Internal Receiver 패턴

도메인 간 직접 의존을 허용하지 않는다. `payment` 도메인이 상품 정보를 필요로 할 때, `product` 서비스를 직접 주입받지 않고 다음 구조를 따른다.

1. `payment.application`에서 `ProductPort` 포트 인터페이스 정의
2. `payment.infrastructure.internal`의 `InternalProductAdapter`가 이 포트를 구현
3. 어댑터는 `product.presentation`의 `ProductInternalReceiver` 호출
4. InternalReceiver는 자기 도메인의 `ProductService` 포트를 통해 실제 로직 수행

### Internal Receiver 호출 흐름

```mermaid
sequenceDiagram
    participant PUC as payment<br/>UseCase
    participant PORT as payment<br/>ProductPort
    participant ADAPTER as payment.infrastructure<br/>InternalProductAdapter
    participant RECEIVER as product.presentation<br/>ProductInternalReceiver
    participant SVC as product.application<br/>ProductService
    PUC ->> PORT: getProductInfoById(productId)
    Note over PORT: 인터페이스 호출<br/>(application 레이어)
    PORT ->> ADAPTER: 구현체 위임<br/>(Spring 주입)
    ADAPTER ->> RECEIVER: getProductInfoById(productId)
    Note over ADAPTER, RECEIVER: 도메인 경계 통과<br/>DTO 변환 수행
    RECEIVER ->> SVC: getById(productId)
    SVC -->> RECEIVER: Product (도메인 객체)
    RECEIVER -->> ADAPTER: ProductInfoResponse (DTO)
    ADAPTER -->> PORT: ProductInfo (payment 도메인 DTO)
    PORT -->> PUC: ProductInfo
```

이를 통해 도메인이 다른 도메인의 **내부 구현이 아닌 "공개된 인터페이스"에만 의존**하게 된다. JPA 조인이나 리포지토리 공유 없이 각 도메인이 자체 저장소를 소유한다.

### 실제 적용 현황

| 호출 도메인    | 포트 인터페이스             | 어댑터                             | InternalReceiver                 |
|-----------|----------------------|---------------------------------|----------------------------------|
| `payment` | `ProductPort`        | `InternalProductAdapter`        | `ProductInternalReceiver`        |
| `payment` | `UserPort`           | `InternalUserAdapter`           | `UserInternalReceiver`           |
| `payment` | `PaymentGatewayPort` | `InternalPaymentGatewayAdapter` | `PaymentGatewayInternalReceiver` |

---

## payment 도메인 상세 구조

결제 핵심 로직이 있는 `payment` 도메인의 주요 구성이다.

```
payment/
├── domain
│   ├── PaymentEvent.java         # 결제 이벤트 (핵심 애그리게이트 — 상태 머신 보유)
│   ├── PaymentOrder.java         # 주문 정보 (상품·금액·수량)
│   ├── PaymentOutbox.java        # 비동기 처리 추적 — 원자적 선점, 백오프 스케줄링
│   ├── PaymentHistory.java       # 상태 변경 이력 기록
│   ├── RecoveryDecision.java     # 복구 결정 값 객체 (PG 상태 → 6가지 결정 분기)
│   ├── RetryPolicy.java          # 재시도 정책 (maxAttempts, backoffType, delays)
│   └── enums
│       ├── PaymentEventStatus.java   # READY / IN_PROGRESS / RETRYING / DONE / FAILED / CANCELED / PARTIAL_CANCELED / EXPIRED / QUARANTINED
│       ├── PaymentOutboxStatus.java  # PENDING / IN_FLIGHT / DONE / FAILED
│       └── BackoffType.java          # FIXED / EXPONENTIAL
│
├── application
│   ├── port
│   │   ├── PaymentGatewayPort.java       # PG 독립 인터페이스 (승인/취소/상태조회)
│   │   ├── ProductPort.java              # 상품 조회·재고 차감/복원
│   │   ├── UserPort.java                 # 사용자 조회
│   │   ├── PaymentEventRepository.java   # 결제 이벤트 저장소 포트
│   │   ├── PaymentOutboxRepository.java  # Outbox 저장소 포트
│   │   ├── IdempotencyStore.java         # 멱등성 캐시 포트
│   │   └── out
│   │       └── PaymentConfirmPublisherPort.java  # 채널 publish 포트
│   ├── usecase
│   │   ├── PaymentCommandUseCase.java           # 상태 변경 명령 (done/fail/toRetrying/quarantine)
│   │   ├── PaymentLoadUseCase.java              # 조회 전용
│   │   ├── PaymentOutboxUseCase.java            # Outbox 생명주기
│   │   ├── PaymentFailureUseCase.java           # 실패 라우팅
│   │   ├── PaymentTransactionCoordinator.java   # @Transactional 경계 정의
│   │   ├── PaymentCreateUseCase.java            # 결제 생성
│   │   ├── OrderedProductUseCase.java           # 주문 상품 처리
│   │   └── OrderedUserUseCase.java              # 주문 사용자 처리
│   └── (OutboxAsyncConfirmService, PaymentCheckoutServiceImpl ...)
│
├── infrastructure
│   ├── gateway
│   │   ├── PaymentGatewayFactory.java        # PG 전략 선택 팩토리
│   │   ├── PaymentGatewayStrategy.java       # PG 전략 인터페이스
│   │   └── toss
│   │       └── TossPaymentGatewayStrategy.java  # PG사 구현체
│   ├── internal
│   │   ├── InternalPaymentGatewayAdapter.java   # PaymentGatewayPort 구현
│   │   ├── InternalProductAdapter.java          # ProductPort 구현
│   │   └── InternalUserAdapter.java             # UserPort 구현
│   ├── idempotency
│   │   └── IdempotencyStoreImpl.java            # Caffeine 캐시 기반 멱등성 구현
│   ├── publisher
│   │   └── OutboxImmediatePublisher.java        # ApplicationEventPublisher 기반 채널 발행
│   └── repository
│       └── (JPA 엔티티, Spring Data 리포지토리, 포트 구현체)
│
├── presentation
│   ├── PaymentController.java        # HTTP 엔드포인트 (confirm → 202 Accepted)
│   ├── PaymentAdminController.java   # 관리자 엔드포인트
│   └── port
│       ├── PaymentConfirmService.java    # 인바운드 포트 (confirm)
│       ├── PaymentCheckoutService.java   # 인바운드 포트 (checkout)
│       └── PaymentStatusService.java     # 인바운드 포트 (상태 조회)
│
├── scheduler
│   ├── OutboxImmediateWorker.java    # SmartLifecycle — VT 워커, 채널 take() 즉시 처리
│   ├── OutboxProcessingService.java  # 복구 사이클 핵심 로직 (ImmediateWorker/OutboxWorker 공유)
│   ├── OutboxWorker.java             # 5초 주기 폴링 폴백 워커
│   └── PaymentScheduler.java         # 만료 처리 (READY → EXPIRED, 5분 주기)
│
└── listener
    ├── OutboxImmediateEventHandler.java  # @TransactionalEventListener(AFTER_COMMIT) — 채널 offer
    └── PaymentHistoryEventListener.java  # 상태 변경 이력 기록
```

---

## 설계 결정 요약

| 결정                                                       | 이유                                                                             |
|----------------------------------------------------------|--------------------------------------------------------------------------------|
| 헥사고날 아키텍처 채택                                             | 도메인 로직을 외부 인프라(DB, PG사 API)로부터 격리. 포트 인터페이스에 Fake 구현체를 주입하여 실제 외부 의존 없이 테스트 가능 |
| Internal Receiver 패턴                                     | 도메인 간 직접 의존 제거. 각 도메인이 자체 저장소를 소유하며, 공개된 DTO 인터페이스로만 통신하여 교체/분리 용이             |
| 4레이어 고정 (domain/application/infrastructure/presentation) | 모든 도메인이 동일한 구조를 따르므로 코드 탐색이 예측 가능. 새 도메인 추가 시 골격이 즉시 결정됨                       |
| `PaymentTransactionCoordinator` 집중                       | TX 경계를 한 곳에 모아 트랜잭션 범위를 명시적으로 관리. 개별 유즈케이스가 TX를 직접 관리하면 경계가 분산되어 추적이 어려움       |
| PG 전략 패턴 (`PaymentGatewayStrategy`)                      | PG사 교체 시 새 전략 구현체만 추가. `PaymentGatewayFactory`가 런타임에 전략을 선택                    |
| `PaymentConfirmChannel` 디커플링                             | HTTP 스레드와 Worker 스레드를 분리하여 confirm 응답 지연 제거. 큐 오버플로우 시 OutboxWorker가 폴백 처리     |
| `RETRYING` / `QUARANTINED` 상태                            | 재시도 중인 건과 자동 복구 불가 건을 명확히 구분. 관리자 개입이 필요한 건을 식별 가능                             |

---

## 설계 원칙 요약

| 원칙          | 적용 방법                                           |
|-------------|-------------------------------------------------|
| **도메인 독립성** | 도메인 간 직접 의존 금지, Internal Receiver 통해 협력         |
| **PG 독립성**  | `PaymentGatewayPort` 인터페이스 + 전략 패턴으로 PG 구현체 추상화 |
| **테스트 용이성** | 포트 인터페이스에 Fake 구현체를 주입, 실제 외부 의존 없이 시나리오 테스트    |
| **비동기 안전성** | Outbox 패턴으로 "최소 1회 처리" 보장, 채널 오버플로우 시 폴링 폴백     |

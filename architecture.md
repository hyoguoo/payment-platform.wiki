# 프로젝트 아키텍처

> 헥사고날 아키텍처(포트/어댑터) 기반 도메인 분리 설계

---

<img width="100%" alt="architecture" src="https://github.com/user-attachments/assets/26cb69e5-6c89-479e-8181-4dd6a13c5eb5">

---

## 도메인 구성

```
com.hyoguoo.paymentplatform
├── core              # 공통 인프라
├── payment           # 결제 도메인 (핵심)
├── paymentgateway    # PG 연동 도메인
├── product           # 상품 도메인
├── user              # 사용자 도메인
└── coupon            # 쿠폰 도메인
```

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

### 레이어별 의존 방향

```
presentation → application → domain
infrastructure → application (포트 구현)
```

`application`은 `infrastructure`를 모른다. 포트 인터페이스만 정의하고,
스프링이 구현체(`infrastructure`)를 주입한다.

---

## 도메인 간 협력 — Internal Receiver 패턴

도메인 간 직접 의존을 허용하지 않는다.
`payment` 도메인이 상품 정보를 필요로 할 때, `product` 서비스를 직접 주입받지 않는다.

```
payment.application
  → PaymentGatewayPort (포트 인터페이스)
      ↓ (구현)
payment.infrastructure.internal
  → InternalPaymentGatewayAdapter
      → paymentgateway.presentation.PaymentGatewayInternalReceiver (내부 수신자)
          → paymentgateway.application (실제 로직)
```

각 도메인의 `presentation` 레이어에 `InternalReceiver`를 두어 외부 도메인의 진입점으로 사용한다.
이를 통해 도메인이 다른 도메인의 내부 구현이 아닌 "공개된 인터페이스"에만 의존하게 된다.

---

## payment 도메인 상세 구조

결제 핵심 로직이 있는 `payment` 도메인의 주요 구성이다.

```
payment/
├── domain
│   ├── PaymentEvent.java         # 결제 이벤트 (핵심 애그리거트)
│   ├── PaymentOrder.java         # 주문 정보
│   ├── PaymentOutbox.java        # 비동기 처리 추적용 Outbox
│   ├── PaymentHistory.java       # 상태 변경 이력
│   └── enums
│       ├── PaymentEventStatus.java   # READY / IN_PROGRESS / DONE / FAILED / UNKNOWN
│       └── PaymentOutboxStatus.java  # PENDING / IN_FLIGHT / DONE
│
├── application
│   ├── port
│   │   ├── PaymentGatewayPort.java       # PG 독립 인터페이스
│   │   ├── PaymentEventRepository.java
│   │   ├── PaymentOutboxRepository.java
│   │   ├── IdempotencyStore.java         # 멱등성 캐시 포트
│   │   └── out
│   │       └── PaymentConfirmPublisherPort.java  # 채널 publish 포트
│   ├── usecase                           # 유즈케이스 단위 인터페이스
│   └── (ServiceImpl, OutboxAsyncConfirmService ...)
│
├── infrastructure
│   ├── gateway
│   │   ├── PaymentGatewayFactory.java        # PG 전략 선택
│   │   ├── PaymentGatewayStrategy.java       # PG 전략 인터페이스
│   │   └── toss
│   │       └── TossPaymentGatewayStrategy.java
│   ├── idempotency
│   │   └── IdempotencyStoreImpl.java         # Caffeine 캐시 구현
│   ├── internal
│   │   ├── InternalPaymentGatewayAdapter.java
│   │   ├── InternalProductAdapter.java
│   │   └── InternalUserAdapter.java
│   └── publisher
│       └── OutboxImmediatePublisher.java     # 채널 offer 구현
│
├── listener
│   ├── OutboxImmediateEventHandler.java  # TX 커밋 후 채널 offer
│   └── PaymentHistoryEventListener.java  # 상태 변경 이력 기록
│
├── presentation
│   ├── PaymentController.java
│   └── PaymentAdminController.java
│
└── scheduler
    ├── OutboxImmediateWorker.java  # 채널 기반 VT 워커 (실시간)
    ├── OutboxWorker.java           # 폴링 폴백 워커
    └── PaymentScheduler.java       # UNKNOWN 상태 복구 스케줄러
```

---

## core 도메인

비즈니스 도메인과 무관한 공통 인프라를 담는다.

```
core/
├── channel
│   └── PaymentConfirmChannel.java   # LinkedBlockingQueue 래퍼
├── common
│   ├── aspect                       # @PublishDomainEvent AOP
│   ├── log                          # LogFmt, MaskingPatternLayout
│   ├── metrics                      # Micrometer 커스텀 메트릭
│   └── infrastructure               # HTTP 클라이언트, UUID/DateTime 제공자
└── config                           # JPA, QueryDSL, Scheduler, Web 설정
```

---

## 설계 원칙 요약

| 원칙          | 적용 방법                                           |
|-------------|-------------------------------------------------|
| **도메인 독립성** | 도메인 간 직접 의존 금지, Internal Receiver 통해 협력         |
| **PG 독립성**  | `PaymentGatewayPort` 인터페이스 + 전략 패턴으로 PG 구현체 추상화 |
| **테스트 용이성** | 포트 인터페이스에 Fake 구현체를 주입, 실제 외부 의존 없이 시나리오 테스트    |
| **비동기 안전성** | Outbox 패턴으로 "최소 1회 처리" 보장, 채널 오버플로우 시 폴링 폴백     |

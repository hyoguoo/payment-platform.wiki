# 프로젝트 아키텍처 — 4서비스 MSA + 헥사고날 레이어

> 결제 도메인을 4개 비즈니스 서비스 + Eureka + Gateway 로 분해한 MSA 시스템.
> 각 서비스는 동일한 hexagonal 6패키지 구조로 도메인을 외부 인프라로부터 격리한다.
> 서비스 간 통신은 코드 의존이 아니라 HTTP(OpenFeign + LB) 또는 Kafka 메시지로만 이루어진다.

---

## 배경

결제 플랫폼은 단일 모놀리스에서 4개 비즈니스 서비스로 분해된 상태다.
모놀리스 시점의 한계(도메인 결합 / schema 결합 / 단일 배포)를 끊고 결제 도메인을 MSA 운영 관점에서 다루기 위함이다.

분해의 의사결정 / 비용 / 끊은 결합 ↔ 새로 만든 자산 등 전반은 [msa-transition](msa-transition) 위키에서 자세히 다룬다.

---

## 4서비스 토폴로지

```mermaid
flowchart LR
    Browser["브라우저"]

    subgraph Edge
        GW["gateway:8090"]
        E["eureka:8761"]
    end

    subgraph Apps["MSA 4서비스"]
        Pay["payment-service"]
        Pg["pg-service"]
        Prod["product-service"]
        Usr["user-service"]
    end

    subgraph Stores
        MyP[("mysql-payment:3306")]
        MyG[("mysql-pg:3308")]
        MyPr[("mysql-product:3309")]
        MyU[("mysql-user:3310")]
        RedD[("redis-dedupe:6379")]
        RedS[("redis-stock:6380")]
    end

    subgraph Bus
        K[("Kafka:9092")]
    end

    Browser -->|" HTTP /api/v1/payments/* "| GW
    GW --> Pay & Prod & Usr
    Pay & Pg & Prod & Usr -. heartbeat .-> E
    Pay --> MyP
    Pg --> MyG
    Prod --> MyPr
    Usr --> MyU
    Pay --> RedD
    Pg --> RedD
    Prod --> RedD
    Pay --> RedS
    Pay <-->|payment . commands . confirm / payment . events . confirmed| K
    K <--> Pg
    Pay -->|payment . events . stock - committed| K
    K --> Prod
    Pg -->|HTTP| Vendor["Toss / NicePay"]
    Pay -->|HTTP product/user 조회| Prod
    Pay -->|HTTP user 조회| Usr
```

### 모듈 구성 (6 Gradle 모듈)

|        모듈         |                                역할                                |
|:-----------------:|:----------------------------------------------------------------:|
| `payment-service` | 결제 도메인 본체 — checkout / confirm / status. 비동기 confirm 사이클의 상태 SoT |
|   `pg-service`    |        PG 벤더(Toss / NicePay) 호출 격리. Kafka 양방향 confirm 처리         |
| `product-service` |    상품 + 재고 도메인. payment-service 의 HTTP 조회와 Kafka stock 이벤트 처리    |
|  `user-service`   |                사용자 도메인. payment-service 의 HTTP 조회                |
|     `gateway`     |        Spring Cloud Gateway — 단일 진입점(8090). Eureka 기반 라우팅        |
|  `eureka-server`  |                    Netflix Eureka — 서비스 디스커버리                    |

각 비즈니스 서비스는 독립 MySQL 인스턴스를 가지며, 두 Redis(`redis-dedupe`, `redis-stock`) 를 용도별로 분리해 공유한다.
Kafka 는 양방향 메시징 인프라다.

---

## Hexagonal 6패키지 — 4서비스 공통

각 비즈니스 서비스는 동일한 hexagonal 6패키지 구조로 구성했다.

|       패키지        |                                           역할                                           |               의존 방향                |
|:----------------:|:--------------------------------------------------------------------------------------:|:----------------------------------:|
|     `domain`     |                  순수 도메인 — Entity, Value Object, 도메인 서비스. Spring 의존 없음                  |           의존 없음 (가장 안쪽)            |
|  `application`   |              Use case + 입력 포트(`port.in`) + 출력 포트(`port.out`). Spring 만 의존              |             `domain` 만             |
|  `presentation`  |                 HTTP 진입(`Controller`, request/response DTO). 입력 포트 호출                  |      `application.port.in` 만       |
| `infrastructure` | 출력 포트 어댑터 — JPA Repository, Kafka Publisher/Consumer, HTTP 클라이언트, Redis 어댑터, Scheduler |   `application.port.out` 만 (구현)    |
|      `core`      |     횡단 관심사 — `@Configuration`, AOP, MDC/LogFmt, Filter, KafkaProducer/Consumer 설정      |      모든 layer 가능 (인프라 wiring)      |
|   `exception`    |                                    도메인·애플리케이션 예외 계층                                    | `domain` / `application` 에서만 throw |

### 핵심 규칙

- 도메인 → 외부 의존 0. JPA·Spring 어노테이션 금지
- 입력 포트(`port.in`) 는 use case 인터페이스. presentation 만 호출
- 출력 포트(`port.out`) 는 의존성 역전 인터페이스. application 이 정의, infrastructure 가 구현
- AOP·이벤트 발행 같은 횡단 관심사는 `core` 또는 `infrastructure/listener` 에서만

### 의존 방향 다이어그램

```mermaid
flowchart TB
    classDef domainLayer fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef appLayer fill: #D6EAF8,color: #1B4F72,stroke: #2E86C1
    classDef infraLayer fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef presLayer fill: #F3E5F5,color: #4A148C,stroke: #7B1FA2
    classDef springLayer fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    PRES[presentation Controller / KafkaListener]:::presLayer
    APP[application 유즈케이스 / 포트 인터페이스]:::appLayer
    DOMAIN[domain 엔티티 / 값 객체 / 상태 전환]:::domainLayer
    INFRA[infrastructure JPA / Feign / Kafka / Redis]:::infraLayer
    SPRING[Spring IoC Container]:::springLayer
    PRES -->|인바운드 포트 호출| APP
    APP -->|도메인 객체 사용| DOMAIN
    INFRA -->|아웃바운드 포트 구현| APP
    SPRING -.->|포트 - 구현체 주입| INFRA
    SPRING -.->|포트 - 구현체 주입| APP
```

---

## 서비스 간 협력 — HTTP + Kafka

도메인 간 직접 의존(in-process method call) 은 분해 시점에 모두 끊었다.
모놀리스 시절의 Internal Receiver 패턴은 폐기되었고, 두 가지 통신 채널로 대체되었다.

### HTTP (OpenFeign + Spring Cloud LoadBalancer)

payment-service 가 product-service / user-service 의 조회성 데이터를 읽을 때 사용한다.

|     호출     |             경로              |     Feign 클라이언트      |
|:----------:|:---------------------------:|:--------------------:|
| product 조회 | `GET /api/v1/products/{id}` | `ProductFeignClient` |
|  user 조회   |  `GET /api/v1/users/{id}`   |  `UserFeignClient`   |

- Eureka 디스커버리 기반 round-robin 분산
- `*FeignConfig.ErrorDecoder` 가 4xx/5xx 를 도메인 예외로 매핑
- `connectTimeout: 2000ms` / `readTimeout: 5000ms` (내부 호출 baseline)

### Kafka (이벤트 드리븐 코레오그래피)

상태 변경 / 결과 통지 / DLQ 격리는 모두 Kafka 토픽으로 흐른다.

- payment-service ↔ pg-service — `payment.commands.confirm` / `payment.events.confirmed` 양방향
- payment-service → product-service — `payment.events.stock-committed` 단방향
- pg-service self-loop retry — `payment.commands.confirm` 자기 자신에 attempt 헤더 동행 재발행
- DLQ 2종 — `payment.commands.confirm.dlq` (pg-service 자동 처리) / `payment.events.confirmed.dlq` (수동)

토픽 카탈로그와 3자 코레오그래피 시퀀스는 [event-driven-choreography](event-driven-choreography) 위키에서 자세히 다룬다.

---

## payment-service 상세 구조

결제 핵심 로직이 있는 `payment-service` 의 디렉토리 구성이다.

```
payment-service/src/main/java/com/hyoguoo/paymentplatform/payment/
├── domain/                # 순수 도메인
│   ├── PaymentEvent.java          # 결제 애그리게이트 — 상태 머신
│   ├── PaymentOrder.java
│   ├── PaymentOutbox.java         # outbox 도메인 모델
│   ├── StockOutbox.java
│   ├── PaymentHistory.java
│   ├── RecoveryDecision.java
│   └── enums/
│       ├── PaymentEventStatus.java     # READY / IN_PROGRESS / RETRYING / DONE / FAILED / CANCELED / PARTIAL_CANCELED / EXPIRED / QUARANTINED
│       └── PaymentOutboxStatus.java    # PENDING / IN_FLIGHT / DONE / FAILED
│
├── application/           # Use case + 포트
│   ├── port/
│   │   ├── in/                    # 입력 포트 (PaymentConfirmService 등)
│   │   └── out/                   # 출력 포트 — 도메인 → 인프라 의존성 역전
│   │       ├── PaymentEventRepository.java
│   │       ├── PaymentOutboxRepository.java
│   │       ├── EventDedupeStore.java       # Redis dedupe 포트
│   │       ├── IdempotencyStore.java       # checkout 멱등성
│   │       ├── StockCachePort.java         # 재고 선차감 캐시
│   │       └── messaging/                  # Kafka 발행 포트
│   ├── usecase/
│   │   ├── PaymentConfirmResultUseCase.java   # 결과 메시지 처리 (two-phase lease)
│   │   ├── PaymentTransactionCoordinator.java # @Transactional 경계 정의
│   │   ├── PaymentCommandUseCase.java
│   │   ├── PaymentLoadUseCase.java
│   │   ├── PaymentOutboxUseCase.java
│   │   ├── QuarantineCompensationHandler.java
│   │   └── ...
│   ├── service/
│   │   ├── OutboxAsyncConfirmService.java     # confirm 오케스트레이터
│   │   ├── OutboxRelayService.java            # outbox claim → 발행
│   │   ├── StockOutboxRelayService.java
│   │   └── PaymentReconciler.java             # IN_PROGRESS 복구 스캐너
│   └── messaging/
│       └── PaymentTopics.java                 # 토픽명 상수
│
├── infrastructure/        # 출력 포트 어댑터
│   ├── entity/                         # JPA Entity
│   ├── repository/                     # JPA Repository 구현 (출력 포트 어댑터)
│   ├── messaging/
│   │   ├── publisher/                  # KafkaMessagePublisher / StockOutboxKafkaPublisher
│   │   └── consumer/                   # ConfirmedEventConsumer
│   ├── adapter/http/feign/             # ProductFeignClient / UserFeignClient (CLIENT-SIDE-LB Phase B)
│   ├── cache/                          # StockCacheRedisAdapter
│   ├── dedupe/                         # EventDedupeStoreRedisAdapter (two-phase lease)
│   ├── idempotency/                    # IdempotencyStoreRedisAdapter
│   ├── scheduler/                      # OutboxWorker / StockOutboxWorker / PaymentScheduler
│   ├── listener/                       # OutboxImmediateEventHandler / StockOutboxImmediateEventHandler (AFTER_COMMIT)
│   ├── aspect/                         # DomainEventLoggingAspect / PaymentStatusMetricsAspect (AOP 구현)
│   └── metrics/                        # Micrometer 메트릭 등록
│
├── application/aspect/annotation/      # AOP 어노테이션 정의 (@PublishDomainEvent / @PaymentStatusChange)
│
├── presentation/          # HTTP 진입점
│   ├── controller/
│   │   ├── PaymentController.java
│   │   └── PaymentAdminController.java
│   └── dto/
│
├── core/                  # 횡단 관심사
│   ├── common/
│   │   ├── log/                        # LogFmt (모든 서비스 공통 위치)
│   │   ├── aspect/                     # 가벼운 메타 aspect 어노테이션
│   │   ├── dto/ exception/ infrastructure/ metrics/ service/   # 공통 유틸 묶음 (payment-service 한정)
│   │   └── ...
│   ├── config/
│   │   ├── AsyncConfig.java            # 가상 스레드 executor 빈 정의 (outboxRelayExecutor 등)
│   │   ├── KafkaConfig.java
│   │   └── concurrent/
│   │       └── ContextAwareVirtualThreadExecutors.java   # OTel + MDC 이중 래핑 VT executor 헬퍼
│   └── response/                        # 공통 응답 wrapper
│
└── exception/             # 예외 계층
```

비슷한 구조를 `pg-service` / `product-service` / `user-service` 가 그대로 갖는다.

---

## 핵심 설계 결정

|                    결정                    |                         적용 위치 / 사유                         |
|:----------------------------------------:|:----------------------------------------------------------:|
|        4서비스 MSA + DB per service         |               모놀리스 결합 차단. 통신은 HTTP / Kafka 만               |
|         Hexagonal 6패키지 (4서비스 공통)         |            도메인을 외부 인프라로부터 격리, 패키지 룰 통일로 학습 비용 0            |
|         비동기 confirm + Kafka 양방향          |       외부 PG 호출의 응답 시간을 결제 응답에서 분리. HTTP 202 + 폴링 모델        |
|             Outbox 패턴 (3 모델)             |       dual-write 차단 — 트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶음        |
|       Dedupe 저장소 결정 (3 서비스 다른 저장소)       |   dedupe 가 후속 작업과 같은 RDB 자원 변경 시 RDB / lease 의미 시 Redis    |
|          AMOUNT_MISMATCH 양방향 방어          |        pg 발행 시 amount non-null 강제, payment 수신 시 대조         |
|      Final Confirmation Gate (FCG)       |         복구 사이클 한도 소진 시 벤더 getStatus 1회 재조회 후 격리 결정         |
| Client-side Load Balancing (Phase A → B) | LoadBalanced WebClient → OpenFeign 두 단계 도입. round-robin 분산 |
|                 공용 모듈 금지                 |         각 서비스가 토픽명 / DTO / 상수 모두 독립 선언. 코드 의존 0 정책         |

---

## 관련 위키

- [msa-transition](msa-transition) — 모놀리스에서 4서비스 MSA로의 분해 결정
- [event-driven-choreography](event-driven-choreography) — Kafka 토픽 카탈로그와 3자 코레오그래피 시퀀스
- [outbox-pattern](outbox-pattern) — 트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶는 발행 보장 메커니즘
- [message-delivery-and-dedupe](message-delivery-and-dedupe) — at-least-once + 멱등성 + DLQ
- [trace-propagation](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파

# 시나리오 테스트 — 외부 의존성 제어를 통한 예외 상황 검증

> Phase 3 · 운영 가시성 및 안정성

> ⚠️ Phase 3 시점 — 이후 변경: 본문의 설명은 모놀리스 시점

---

## 문제 배경

결제 시스템에서 예외 상황 (승인 실패, 타임아웃, 중복 요청 등)을 테스트하려면 PG API가 해당 오류를 반환해야 한다.

- 실제 PG API는 오류 상황을 자유롭게 재현할 수 없고, 테스트마다 API 요청이 발생
- 테스트가 외부 API 상태에 종속되어 불안정하고, 엣지 케이스 검증의 어려움 존재

---

## 해결 접근법: Fake 기반 테스트 환경

`PaymentGatewayPort` 인터페이스로 실제 PG 구현체 대신 시나리오별로 원하는 응답을 반환하는 Fake 구현체를 주입한다.

### 테스트 아키텍처 — Port/Adapter/Fake 관계

Port-Adapter 경계를 활용하여, 테스트 시 Adapter 계층만 Fake로 교체한다.

- 도메인과 애플리케이션 계층은 프로덕션 코드 그대로 실행
- 보상 TX 등 핵심 로직을 실제 환경과 동일하게 검증 가능

```mermaid
flowchart LR
    classDef port fill: #D6EAF8,color: #1B4F72,stroke: #2E86C1
    classDef adapter fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef fake fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef domain fill: #F5F5F5,color: #212121,stroke: #9E9E9E

    subgraph 도메인애플리케이션
        UC["PaymentCommandUseCase"]:::domain
        PORT_GW["PaymentGatewayPort"]:::port
        PORT_REPO["PaymentEventRepository"]:::port
        PORT_PRODUCT["ProductRepository"]:::port
        PORT_IDEM["IdempotencyStore"]:::port
    end

    subgraph 프로덕션 Adapter
        ADAPTER["InternalPaymentGatewayAdapter"]:::adapter
        STRATEGY["PaymentGatewayStrategy"]:::adapter
        TOSS_OP["TossOperator"]:::adapter
        HTTP_OP["HttpOperator"]:::adapter
    end

    subgraph 테스트 Fake
        FAKE_HTTP["FakeTossHttpOperator"]:::fake
        FAKE_TOSS["FakeTossOperator"]:::fake
        FAKE_REPO["FakePaymentEventRepository"]:::fake
        FAKE_PRODUCT["FakeProductRepository"]:::fake
        FAKE_IDEM["FakeIdempotencyStore"]:::fake
    end

    UC --> PORT_GW
    UC --> PORT_REPO
    UC --> PORT_PRODUCT
    UC --> PORT_IDEM
    PORT_GW -.->|프로덕션| ADAPTER --> STRATEGY --> TOSS_OP --> HTTP_OP
    PORT_GW -.->|단위 테스트| FAKE_TOSS
    HTTP_OP -.->|통합 테스트| FAKE_HTTP
    PORT_REPO -.->|단위 테스트| FAKE_REPO
    PORT_PRODUCT -.->|단위 테스트| FAKE_PRODUCT
    PORT_IDEM -.->|단위 테스트| FAKE_IDEM
```

---

## 테스트 격리 전략

### 통합 테스트 격리

```mermaid
flowchart TD
    classDef infra fill: #D6EAF8,color: #1B4F72,stroke: #2E86C1
    classDef config fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef cleanup fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef test fill: #D5F5E3,color: #0E6251,stroke: #28B463
    A["BaseIntegrationTest"]:::config
    A --> B["Testcontainers MySQL 8.0\nwithReuse(true)"]:::infra
    A --> C["@ActiveProfiles('test')\nddl-auto: create-drop"]:::config
    A --> D["@Sql('/data-test.sql')\n시드 데이터 주입"]:::config
    A --> E["@TestConfiguration\nFakeTossHttpOperator Bean\nTestLocalDateTimeProvider Bean"]:::config
    F["각 테스트 클래스"]:::test --> G["@BeforeEach\ndeleteAllInBatch\nclearErrorInPostRequest\nsetDelayRange(0,0)"]:::cleanup
    F --> H["테스트 실행"]:::test
    F --> I["DB 상태 검증\n(JpaRepository 직접 조회)"]:::test
```

통합 테스트는 `BaseIntegrationTest`를 상속한다. 핵심 격리 요소는 다음과 같다.

|      요소       |                  방법                  |                          목적                          |
|:---------------:|:--------------------------------------:|:------------------------------------------------------:|
|     DB 격리     | `@BeforeEach`에서 `deleteAllInBatch()` |               테스트 간 데이터 오염 방지               |
| 컨테이너 재사용 |  `withReuse(true)` + static 블록 기동  |    테스트 클래스 간 컨테이너 공유로 기동 시간 절감     |
|  프로파일 분리  |         `application-test.yml`         |        스케줄러 비활성화, 테스트 전용 설정 적용        |
|   시드 데이터   |        `@Sql("/data-test.sql")`        |      User, Product 등 기본 참조 데이터 일관 주입       |
|    시간 고정    |      `TestLocalDateTimeProvider`       | `LocalDateTime.now()` 고정으로 시간 의존 테스트 안정화 |

---

## 검증 시나리오 상세

### 통합 테스트 — PaymentControllerTest

`BaseIntegrationTest`를 상속하며, `FakeTossHttpOperator`로 PG 응답을 제어한다.

|         시나리오          |                    Fake 설정                    |                      검증 내용                      |
|:-------------------------:|:-----------------------------------------------:|:---------------------------------------------------:|
|         정상 승인         |                 기본(에러 없음)                 |  DONE 전환, PaymentOrder SUCCESS, 재고 감소량 일치  |
|      재고 부족 실패       |                      기본                       |              FAILED 전환, 재고 미변경               |
|    Non-Retryable 오류     |  `addErrorInPostRequest(INVALID_STOPPED_CARD)`  |               FAILED 전환, 재고 복구                |
|       Checkout 생성       |                      기본                       |     READY 상태, NOT_STARTED, orderId·금액 일치      |
|      DONE 상태 조회       |                데이터 직접 삽입                 |        200 OK, status=DONE, approvedAt 존재         |
|      READY 상태 조회      |                데이터 직접 삽입                 |              200 OK, status=PROCESSING              |
|  존재하지 않는 주문 조회  |                      없음                       |                    404 Not Found                    |

### 통합 테스트 — PaymentCheckoutConcurrencyIntegrationTest

멱등성 키 기반 동시성 제어를 검증한다.

|      시나리오      |                     검증 내용                      |
|:------------------:|:--------------------------------------------------:|
|  동시 N개 동일 키  |  `CountDownLatch` 동기화, PaymentEvent 1개만 생성  |
|    순차 동일 키    |         첫 요청 201 Created, 재요청 200 OK         |
|  동시 N개 다른 키  |             PaymentEvent N개 독립 생성             |

---

## 결과

![시나리오 테스트 결과](https://github.com/user-attachments/assets/3bb72ac9-b8ae-4629-b799-6546a7ee9640)

---

## 관련 위키

- [PG 연동 전략](pg-strategy) — `PaymentGatewayPort` / `PaymentGatewayStrategy` 인터페이스 설계와 PG 벤더 교체 전략
- [아키텍처](architecture) — 헥사고날 아키텍처의 Port-Adapter 경계 규칙과 모듈 구조

---

## 참고

- 블로그 포스트: [외부 의존성 제어를 통한 결제 프로세스 다양한 시나리오 검증](https://hyoguoo.github.io/blog/payment-system-test)

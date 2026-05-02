# 시나리오 테스트 — 외부 의존성 제어를 통한 예외 상황 검증

> Phase 3 · 운영 가시성 및 안정성

> ⚠️ **Phase 3 시점 — 이후 변경**: 본문에 등장하는 클래스명(`FakeTossHttpOperator` / `TossOperator` 등) 은 모놀리스 시점이며 현재 코드에는 다르게 표현되고 있다.  
> Fake 패턴 자체는 유지되며, 현재는 pg-service 의 `FakePgGatewayStrategy` 등으로 재구성됐다.  
> 현재 시스템은 [architecture](architecture) 참고.

---

## 문제 배경

결제 시스템에서 예외 상황(승인 실패, 타임아웃, 중복 요청 등)을 테스트하려면 실제 Toss API가 해당 오류를 반환해야 한다.
그러나 실제 PG API는 오류 상황을 자유롭게 재현할 수 없고, 테스트마다 실제 카드 결제가 발생한다.

결과적으로 테스트가 외부 API 상태에 종속되어 불안정하고, 엣지 케이스 검증이 사실상 불가능했다.

---

## 해결 접근법: Fake 기반 테스트 환경

`PaymentGatewayPort` 인터페이스를 통해 실제 PG 구현체 대신 Fake 구현체를 주입한다.
Fake는 시나리오별로 원하는 응답을 반환하도록 프로그래밍할 수 있다.

### 테스트 아키텍처 — Port/Adapter/Fake 관계

헥사고날 아키텍처의 Port-Adapter 경계를 활용하여, 테스트 시 Adapter 계층만 Fake로 교체한다.
도메인과 애플리케이션 계층은 프로덕션 코드 그대로 실행되므로 상태 전이, 보상 TX 등 핵심 로직이 실제 환경과 동일하게 검증된다.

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

### 테스트 계층별 Fake 교체 지점

| 테스트 유형                            | 교체 대상                    | Fake 구현체                       | 배치 위치                     |
|-----------------------------------|--------------------------|--------------------------------|---------------------------|
| 통합 테스트 (`BaseIntegrationTest` 상속) | `HttpOperator`           | `FakeTossHttpOperator`         | `src/main` (벤치마크 프로파일 공유) |
| 단위 테스트 (use case)                 | `TossOperator`           | `FakeTossOperator`             | `src/test`                |
| 단위 테스트 (use case)                 | `PaymentEventRepository` | `FakePaymentEventRepository`   | `src/test`                |
| 단위 테스트 (use case)                 | `ProductRepository`      | `FakeProductRepository`        | `src/test`                |
| 단위 테스트 (use case)                 | `IdempotencyStore`       | `FakeIdempotencyStore`         | `src/test`                |
| 통합 테스트 (에러 케이스)                   | `HttpOperator`           | `AdditionalHeaderHttpOperator` | `src/test`                |

---

## Fake 구현체 상세

### FakeTossHttpOperator — 통합 테스트용 HTTP 계층 대체

`src/main/java/.../mock/FakeTossHttpOperator.java`

`HttpOperator` 인터페이스를 구현하며, `src/main`에 위치하여 벤치마크 프로파일(k6)에서도 사용한다.
`BaseIntegrationTest`의 `@TestConfiguration`에서 Bean으로 등록된다.

**관리하는 상태:**

| 필드                                  | 타입        | 역할                 |
|-------------------------------------|-----------|--------------------|
| `minDelayMillis` / `maxDelayMillis` | `int`     | 네트워크 지연 시뮬레이션 범위   |
| `code` / `message`                  | `String`  | 에러 응답 코드/메시지       |
| `isErrorInPostRequest`              | `boolean` | POST 요청 시 에러 반환 여부 |

**제어 메서드 (ReflectionTestUtils 경유):**

| 메서드                                    | 용도                                                                        |
|----------------------------------------|---------------------------------------------------------------------------|
| `setDelayRange(min, max)`              | 응답 지연 범위 설정. `min > readTimeoutMillisLimit`이면 `SocketTimeoutException` 발생 |
| `addErrorInPostRequest(code, message)` | POST 요청에 특정 `TossPaymentErrorCode` 에러 응답 설정                               |
| `clearErrorInPostRequest()`            | 에러 설정 초기화                                                                 |

**동작 방식:**

- `requestGet()`: 항상 `IN_PROGRESS` 상태의 `TossPaymentApiResponse` 반환 (네트워크 지연 시뮬레이션 후)
- `requestPost()`: 지연 시뮬레이션 후, 타임아웃 임계값 초과 시 `ResourceAccessException` 발생
    - 에러 설정 시 `RuntimeException`(에러 JSON 포함) 발생, 그 외 `DONE` 상태 응답 반환

### FakeTossOperator — 단위 테스트용 PG 연동 대체

`src/test/java/.../mock/FakeTossOperator.java`

`TossOperator` 인터페이스를 구현한다. `shouldFail` 플래그로 승인 성공/실패를 제어한다.

**관리하는 상태:**

| 필드                          | 타입        | 역할            |
|-----------------------------|-----------|---------------|
| `shouldFail`                | `boolean` | 승인 실패 여부      |
| `errorCode` / `description` | `String`  | 실패 시 에러 코드/설명 |

**인터페이스 구현:**

| 메서드                                       | 동작                                                           |
|-------------------------------------------|--------------------------------------------------------------|
| `findPaymentInfoByOrderId(orderId)`       | 항상 DONE 상태의 `TossPaymentInfo` 반환 (정상 경로를 고정하여 다른 분기 테스트에 집중) |
| `findPaymentInfoByPaymentKey(paymentKey)` | 항상 DONE 상태의 `TossPaymentInfo` 반환 (정상 경로를 고정하여 다른 분기 테스트에 집중) |
| `confirmPayment(command, key)`            | `shouldFail`이면 `PaymentGatewayApiException`, 아니면 DONE 반환     |
| `cancelPayment(command, key)`             | 항상 CANCELED 상태의 `TossPaymentInfo` 반환                         |

### FakePaymentEventRepository — 상태 보존 인메모리 저장소

`src/test/java/.../mock/FakePaymentEventRepository.java`

`PaymentEventRepository` 인터페이스를 구현하며, `HashMap` 기반으로 `PaymentEvent`와 `PaymentOrder`를 관리한다.
자동 ID 채번(`autoGeneratedEventId`, `autoGeneratedOrderId`)을 통해 실제 DB와 유사한 동작을 제공한다.

**핵심 구현:**

- `saveOrUpdate()`: ID 미할당 시 `ReflectionTestUtils.setField`로 자동 채번 후 저장
- `findByOrderId()`: 조회 시 연관 `PaymentOrder` 목록을 자동 연결(`addPaymentOrderList`)
- `findReadyPaymentsOlderThan()`: READY 상태 + 생성 시각 기준 필터링 (만료 스케줄러 테스트)
- `countByStatus()`, `countByStatusAndExecutedAtBefore()`: 메트릭/모니터링 테스트 지원

### FakeIdempotencyStore — 멱등성 검증

`src/test/java/.../mock/FakeIdempotencyStore.java`

`ConcurrentHashMap` 기반으로 `IdempotencyStore`를 구현한다.
`computeIfAbsent`를 활용하여 동일 키 중복 생성을 원자적으로 방지하고, `IdempotencyResult.hit()` / `miss()`로 히트 여부를 반환한다.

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

| 요소       | 방법                                                  | 목적                                       |
|----------|-----------------------------------------------------|------------------------------------------|
| DB 격리    | `@BeforeEach`에서 `deleteAllInBatch()`                | 테스트 간 데이터 오염 방지                          |
| Fake 초기화 | `clearErrorInPostRequest()` + `setDelayRange(0, 0)` | 이전 테스트의 에러/지연 설정 제거                      |
| 컨테이너 재사용 | `withReuse(true)` + static 블록 기동                    | 테스트 클래스 간 컨테이너 공유로 기동 시간 절감              |
| 프로파일 분리  | `application-test.yml`                              | 스케줄러 비활성화, 테스트 전용 설정 적용                  |
| 시드 데이터   | `@Sql("/data-test.sql")`                            | User, Product 등 기본 참조 데이터 일관 주입          |
| 시간 고정    | `TestLocalDateTimeProvider`                         | `LocalDateTime.now()` 고정으로 시간 의존 테스트 안정화 |

### 단위 테스트 격리

단위 테스트는 Spring 컨텍스트를 사용하지 않는다. `@BeforeEach`에서 Fake/Mock을 수동 생성하고 테스트 대상에 직접 주입한다.
각 테스트 메서드마다 새 인스턴스가 생성되므로 테스트 간 상태 공유가 원천 차단된다.

---

## 검증 시나리오 상세

### 통합 테스트 — PaymentControllerTest

`BaseIntegrationTest`를 상속하며, `FakeTossHttpOperator`를 통해 PG 응답을 제어한다.
JdbcTemplate으로 테스트 데이터를 직접 삽입하고, API 호출 후 DB 상태를 검증한다.

| 시나리오             | 테스트 메서드                                    | Fake 설정                                       | 검증 내용                                    |
|------------------|--------------------------------------------|-----------------------------------------------|------------------------------------------|
| 정상 승인            | `confirmPayment_Success`                   | 기본(에러 없음)                                     | DONE 전환, PaymentOrder SUCCESS, 재고 감소량 일치 |
| 재고 부족 실패         | `confirmPayment_Failure_StockNotEnough`    | 기본                                            | FAILED 전환, 재고 미변경                        |
| Non-Retryable 오류 | `confirmPayment_Failure_NonRetryableError` | `addErrorInPostRequest(INVALID_STOPPED_CARD)` | FAILED 전환, 재고 복구                         |
| Checkout 생성      | `checkout_Success`                         | 기본                                            | READY 상태, NOT_STARTED, orderId·금액 일치     |
| DONE 상태 조회       | `getPaymentStatus_Done_Success`            | 데이터 직접 삽입                                     | 200 OK, status=DONE, approvedAt 존재       |
| READY 상태 조회      | `getPaymentStatus_Processing_Success`      | 데이터 직접 삽입                                     | 200 OK, status=PROCESSING                |
| 존재하지 않는 주문 조회    | `getPaymentStatus_NotFound`                | 없음                                            | 404 Not Found                            |

### 통합 테스트 — PaymentCheckoutConcurrencyIntegrationTest

멱등성 키 기반 동시성 제어를 검증한다.

| 시나리오       | 테스트 메서드                               | 검증 내용                                     |
|------------|---------------------------------------|-------------------------------------------|
| 동시 N개 동일 키 | `checkout_동일_키_동시_요청_결제이벤트_1개만_생성`    | `CountDownLatch` 동기화, PaymentEvent 1개만 생성 |
| 순차 동일 키    | `checkout_동일_키_순차_요청_첫번째_201_두번째_200` | 첫 요청 201 Created, 재요청 200 OK              |
| 동시 N개 다른 키 | `checkout_다른_키_동시_요청_각각_독립_생성`        | PaymentEvent N개 독립 생성                     |

### 통합 테스트 — PaymentGatewayServiceImplErrorCaseTest

`@ParameterizedTest @EnumSource(TossPaymentErrorCode.class)`로 모든 PG 에러 코드에 대한 분류를 검증한다.
`AdditionalHeaderHttpOperator`로 실제 Toss 테스트 헤더(`TossPayments-Test-Code`)를 설정하여 에러 응답을 유도한다.

| 시나리오                | 검증 내용                      |
|---------------------|----------------------------|
| Retryable 에러 코드     | `RETRYABLE_FAILURE` 분류     |
| Non-Retryable 에러 코드 | `NON_RETRYABLE_FAILURE` 분류 |
| 성공 코드               | `SUCCESS` 분류               |

### 단위 테스트 — OutboxProcessingServiceTest

`Mockito.mock()`으로 의존성을 주입하고, 복구 사이클(`OutboxProcessingService`)의 분기별 동작을 검증한다.

| 시나리오                    | 테스트 메서드                                                                  | 검증 내용                        |
|-------------------------|--------------------------------------------------------------------------|------------------------------|
| 선점 실패                   | `process_ClaimFails_Returns`                                             | downstream 호출 없음             |
| 로컬 종결 재진입               | `process_LocalTerminal_RejectsReentry`                                   | Outbox 멱등 종결, PG 호출 없음       |
| PG DONE                 | `process_PgDone_ApprovedAt_CompletesSuccess`                             | 성공 완료 처리 1회                  |
| PG CANCELED             | `process_PgTerminalFail_CompensatesFailure`                              | 보상 TX 1회                     |
| PG 미기록 → 승인 성공          | `process_PgNotFound_AttemptsConfirm_ThenSuccess`                         | 승인 요청 + 성공 완료                |
| PG 미기록 → Retryable      | `process_PgNotFound_AttemptsConfirm_ThenRetryable`                       | 재시도 스케줄 등록                   |
| Retryable 한도 미소진        | `process_RetryableException_UnderLimit_RetriesLater`                     | 재시도                          |
| Retryable 한도 소진         | `process_RetryableException_Exhausted_FcgCallsGetStatus_ThenQuarantines` | 최종 확인 후 격리                   |
| Retryable 소진 + FCG DONE | `process_RetryableException_Exhausted_FcgCallsGetStatus_ThenDone`        | 최종 확인에서 성공 승격                |
| Non-Retryable 즉시 실패     | `process_nonRetryable결과_executePaymentFailureCompensationWithOutbox_호출`  | 보상 TX                        |
| approvedAt null 가드      | `process_GuardMissingApprovedAt_UnderLimit_Retries`                      | approvedAt 없으면 성공 처리 차단, 재시도 |

---

## 설계 원칙

### Fake vs Mock 결정 기준

| 구분                 | 특징               | 사용 기준                        | 프로젝트 내 예시                                                                    |
|--------------------|------------------|------------------------------|------------------------------------------------------------------------------|
| **Mock** (Mockito) | 상태 없음, 호출 검증 중심  | 단순 반환값 지정, 상호작용 검증, 단일 유닛 격리 | `OutboxProcessingServiceTest`의 `PaymentOutboxUseCase` Mock                   |
| **Fake**           | 상태 있음, 실제 로직과 유사 | 복잡한 시나리오, 다중 호출 흐름, 상태 의존 로직 | `FakePaymentEventRepository`(ID 채번+연관 조회), `FakeIdempotencyStore`(원자적 중복 방지) |

PG 연동처럼 여러 호출이 연결되는 흐름은 Fake가 더 적합하다.
Mock은 각 호출을 독립적으로 스텁해야 해서 시나리오 맥락이 코드에서 드러나지 않는다.

### Fake 배치 위치 결정

| 결정                                     | 이유                                                                                                                                 |
|----------------------------------------|------------------------------------------------------------------------------------------------------------------------------------|
| `FakeTossHttpOperator`를 `src/main`에 배치 | 벤치마크 프로파일(k6)에서도 동일 Fake를 재사용해야 하므로, `src/test` 전용으로 두면 벤치마크 시 접근 불가. `@Profile` 조건부 Bean 등록으로 프로덕션 프로파일에서는 활성화되지 않도록 격리           |
| 나머지 Fake를 `src/test`에 배치               | 벤치마크에서 사용하지 않는 Fake는 프로덕션 classpath에 포함될 필요 없음                                                                                     |
| `ReflectionTestUtils` 경유 제어            | `FakeTossHttpOperator`가 `src/main`에 있어 테스트 전용 메서드를 public으로 노출하면 프로덕션 코드에서 오용 가능. `@SuppressWarnings("unused")` + Reflection으로 캡슐화 |

---

## 설계 결정 요약

| 결정                                     | 이유                                                                      |
|----------------------------------------|-------------------------------------------------------------------------|
| Port 인터페이스 기반 Fake 교체                  | 헥사고날 아키텍처의 Port-Adapter 경계를 활용하여 프로덕션 코드 변경 없이 테스트 환경 구성                |
| 통합 테스트에서 `HttpOperator` 계층 교체          | PG 모듈 내부 로직(에러 분류, 응답 매핑)까지 함께 검증. `TossOperator` 교체 시 이 로직이 검증되지 않음    |
| 단위 테스트에서 `TossOperator` 계층 교체          | 도메인/애플리케이션 로직만 빠르게 검증. PG 모듈 내부는 관심 범위 밖                                |
| `@ParameterizedTest @EnumSource` 전수 검증 | 모든 `TossPaymentErrorCode`에 대해 retryable/non-retryable 분류가 올바른지 누락 없이 확인 |
| Testcontainers `withReuse(true)`       | 테스트 클래스 간 컨테이너를 재사용하여 전체 테스트 스위트 실행 시간 단축                               |
| `@Tag("integration")` + `excludeTags`  | 기본 `./gradlew test`에서 통합 테스트 제외. CI 파이프라인에서 단위/통합 테스트 독립 실행 가능          |
| JdbcTemplate 직접 삽입                     | JPA 엔티티 빌더 대신 SQL로 테스트 데이터를 삽입하여 초기 상태를 명시적으로 제어                        |
| `@BeforeEach` Fake 초기화                 | 이전 테스트의 에러/지연 설정이 다음 테스트에 전파되지 않도록 매 테스트 전 초기화                          |
| `CountDownLatch` 동시성 패턴                | 멱등성 키 동시 요청 시나리오에서 스레드 동기화로 race condition을 의도적으로 유발                    |
| `TestLocalDateTimeProvider` 시간 고정      | 만료 처리, 재시도 스케줄링 등 시간 의존 로직의 테스트 안정성 확보                                  |

---

## 결과

![시나리오 테스트 결과](https://github.com/user-attachments/assets/3bb72ac9-b8ae-4629-b799-6546a7ee9640)

---

## 관련 위키

- [PG 연동 전략](pg-strategy) — `PaymentGatewayPort` / `PaymentGatewayStrategy` 인터페이스 설계와 PG 벤더 교체 전략
- [아키텍처](architecture) — 헥사고날 아키텍처의 Port-Adapter 경계 규칙과 모듈 구조
- [상태 관리](state-management) — `PaymentEvent` / `PaymentOutbox` 상태 머신과 복구 사이클 상세

---

## 참고

- 블로그 포스트: [외부 의존성 제어를 통한 결제 프로세스 다양한 시나리오 검증](https://hyoguoo.github.io/blog/payment-system-test)

# 전략 패턴 기반 멀티 PG 연동

> ETC · 설계 유연성

> ⚠️ **모놀리스 시점 — 이후 변화**: 본문에 등장하는 도식은 모놀리스 시점 구조다.  
> 호출 경계도 in-process → Kafka 양방향 confirm 으로 이동.  
> 현재 시스템은 [architecture](architecture) / [event-driven-choreography](event-driven-choreography) 참고.

---

## 문제 배경

결제 게이트웨이(PG)는 시간이 지남에 따라 교체하거나 여러 PG를 동시에 지원해야 할 수 있다.
Application 레이어가 특정 PG 구현체에 직접 의존하면, PG 변경 시 비즈니스 로직 코드를 건드려야 한다.

```
[AS-IS]
PaymentConfirmService → TossPaymentsHttpClient  ← 구현체에 직접 의존
```

이 구조에서는 PG 교체, 다중 PG 지원, 테스트 시 PG 격리 등 모든 변경이 Application 레이어로 전파된다.

---

## 아키텍처 개요

Application 레이어는 `PaymentGatewayPort` 인터페이스에만 의존하고, Infrastructure 레이어에서 전략 패턴으로 실제 PG 구현체를 선택한다.

- 현재 Toss와 NicePay 두 전략이 구현되어 있으며, 결제건마다 `gatewayType`으로 올바른 PG를 라우팅
- `payment` 모듈과 `paymentgateway` 모듈 사이에는 바운디드 컨텍스트 경계가 존재하여 이중 격리 구조 형성

```mermaid
graph TB
    subgraph "Application Layer (payment)"
        Service["PaymentCommandUseCase"]
        Port["PaymentGatewayPort\n(Interface)"]
    end

    subgraph "Infrastructure Layer (payment)"
        Adapter["InternalPaymentGatewayAdapter\n(Port 구현체)"]
        Factory["PaymentGatewayFactory\n(전략 선택)"]
        Strategy["PaymentGatewayStrategy\n(Interface)"]

        subgraph "Strategy Implementations"
            Toss["TossPaymentGatewayStrategy"]
            Nicepay["NicepayPaymentGatewayStrategy"]
        end
    end

    subgraph "Bounded Context 경계"
        TossReceiver["TossGatewayInternalReceiver\n(Toss 진입점)"]
        NicepayReceiver["NicepayGatewayInternalReceiver\n(NicePay 진입점)"]
    end

    subgraph "paymentgateway 도메인"
        TossService["TossApiCallUseCase"]
        NicepayService["NicepayApiCallUseCase"]
        TossAPI["Toss Payments API"]
        NicepayAPI["NicePay API"]
    end

    Service -->|의존| Port
    Port -.->|구현| Adapter
    Adapter -->|위임| Factory
    Factory -->|선택| Strategy
    Strategy -.->|구현| Toss
    Strategy -.->|구현| Nicepay
    Toss -->|호출| TossReceiver
    Nicepay -->|호출| NicepayReceiver
    TossReceiver -->|위임| TossService
    NicepayReceiver -->|위임| NicepayService
    TossService -->|HTTP| TossAPI
    NicepayService -->|HTTP| NicepayAPI
    style Port fill: #e1f5ff,color: #000
    style Strategy fill: #e1f5ff,color: #000
    style Adapter fill: #fff4e1,color: #000
    style Factory fill: #fff4e1,color: #000
    style Toss fill: #e8f5e9,color: #000
    style Nicepay fill: #e8f5e9,color: #000
    style TossReceiver fill: #fce4ec,color: #000
    style NicepayReceiver fill: #fce4ec,color: #000
```

---

## 결제건별 PG 라우팅

결제 승인 요청 시 `PaymentEvent`에 `gatewayType`이 기록되며, 이후 복구 사이클에서도 해당 필드를 읽어 올바른 PG 전략을 선택한다.

```mermaid
flowchart TD
    A[결제 승인 요청] --> B[InternalPaymentGatewayAdapter]
    B --> C{결제건의 gatewayType}
    C -->|TOSS| D[TossPaymentGatewayStrategy]
    C -->|NICEPAY| E[NicepayPaymentGatewayStrategy]
    D --> F[Toss API 호출]
    E --> G["NicePay API 호출\nPOST /v1/payments/{tid}"]
    F --> H{결과}
    G --> I{결과}
    H -->|성공| J[승인 완료]
    H -->|실패| K[에러코드 분류]
    I -->|0000| J
    I -->|2201 중복| L["보상 조회\nGET /v1/payments/{tid}"]
    I -->|기타 에러| K
    L --> M{status=paid + 금액 일치?}
    M -->|일치| J
    M -->|불일치| N[비재시도 실패]
    K -->|재시도 가능| O[재시도]
    K -->|재시도 불가| N
```

`InternalPaymentGatewayAdapter`는 confirm/cancel 시 요청의 `gatewayType`으로,
getStatus 시 `PaymentEvent`에 저장된 `gatewayType`으로 전략을 선택한다.
기존 레코드(gatewayType이 null)는 게이트웨이 타입 해석 시점에 설정 파일의 기본값으로 폴백한다.

---

## 호출 흐름 시퀀스 — Toss

```mermaid
sequenceDiagram
    participant UC as PaymentCommandUseCase
    participant Port as PaymentGatewayPort
    participant Adapter as InternalPaymentGatewayAdapter
    participant Factory as PaymentGatewayFactory
    participant Strategy as TossPaymentGatewayStrategy
    participant Receiver as TossGatewayInternalReceiver
    participant GWService as TossApiCallUseCase
    participant API as Toss Payments API
    UC ->> Port: confirm(request)
    Note over UC,Port: Application Layer 경계
    Port ->> Adapter: confirm(request)
    Adapter ->> Adapter: 게이트웨이 타입 해석
    Adapter ->> Factory: getStrategy(TOSS)
    Factory -->> Adapter: TossPaymentGatewayStrategy
    Adapter ->> Strategy: confirm(request)
    Strategy ->> Strategy: TossConfirmGatewayCommand 생성<br/>(idempotencyKey 포함)
    Note over Strategy,Receiver: Bounded Context 경계
    Strategy ->> Receiver: confirmPayment(TossConfirmRequest)
    Receiver ->> GWService: confirmPayment(command, idempotencyKey)
    GWService ->> API: POST /v1/payments/confirm
    API -->> GWService: TossPaymentInfo
    GWService -->> Receiver: TossPaymentInfo
    Receiver -->> Strategy: TossPaymentResponse
    Strategy ->> Strategy: PaymentConfirmResult로 변환
    Strategy -->> Adapter: PaymentConfirmResult
```

## 호출 흐름 시퀀스 — NicePay

```mermaid
sequenceDiagram
    participant UC as PaymentCommandUseCase
    participant Port as PaymentGatewayPort
    participant Adapter as InternalPaymentGatewayAdapter
    participant Factory as PaymentGatewayFactory
    participant Strategy as NicepayPaymentGatewayStrategy
    participant Receiver as NicepayGatewayInternalReceiver
    participant GWService as NicepayApiCallUseCase
    participant API as NicePay API
    UC ->> Port: confirm(request)
    Port ->> Adapter: confirm(request)
    Adapter ->> Adapter: 게이트웨이 타입 해석
    Adapter ->> Factory: getStrategy(NICEPAY)
    Factory -->> Adapter: NicepayPaymentGatewayStrategy
    Adapter ->> Strategy: confirm(request)
    Strategy ->> Strategy: NicepayConfirmGatewayCommand 생성
    Note over Strategy,Receiver: Bounded Context 경계
    Strategy ->> Receiver: confirmPayment(NicepayConfirmRequest)
    Receiver ->> GWService: confirmPayment(command)
    GWService ->> API: POST /v1/payments/{tid}
    alt 성공 (resultCode=0000)
        API -->> GWService: NicepayPaymentInfo (status=paid)
        GWService -->> Receiver: NicepayPaymentInfo
    else 중복 승인 (resultCode=2201)
        API -->> GWService: 에러 응답
        GWService ->> GWService: handleDuplicateApprovalCompensation
        GWService ->> API: GET /v1/payments/{tid}
        API -->> GWService: NicepayPaymentInfo
        GWService ->> GWService: status==paid AND 금액 일치 검증
        GWService -->> Receiver: NicepayPaymentInfo (보상 성공)
    end
    Receiver -->> Strategy: NicepayPaymentResponse
    Strategy ->> Strategy: PaymentConfirmResult로 변환
    Strategy -->> Adapter: PaymentConfirmResult
```

---

## 이중 격리 구조 — Port 경계와 바운디드 컨텍스트 경계

이 설계에는 두 겹의 격리 경계가 존재한다.

### 첫 번째 경계: Port (헥사고날 아키텍처)

`PaymentGatewayPort`는 Application 레이어와 Infrastructure 레이어를 분리하는 헥사고날 포트다.
`PaymentCommandUseCase`는 이 인터페이스에만 의존하므로, PG 구현 방식이 바뀌어도 유즈케이스 코드는 변경되지 않는다.

```
payment/application/port/PaymentGatewayPort.java          ← 인터페이스
payment/infrastructure/internal/InternalPaymentGatewayAdapter.java  ← 구현체
```

### 두 번째 경계: 바운디드 컨텍스트 (모듈 간 통신)

각 PG 전략은 `paymentgateway` 모듈에 직접 접근하지 않고, PG별 `InternalReceiver`를 경유한다.
Receiver는 `paymentgateway` 도메인의 Presentation 레이어에 위치한 내부 파사드로, HTTP 엔드포인트가 아닌 Java 메서드 호출로 동작한다.

```
[payment 모듈]                                 [paymentgateway 모듈]
TossPaymentGatewayStrategy                     TossGatewayInternalReceiver
  → TossGatewayInternalReceiver                  → TossApiCallUseCase (Port)
                                                   → HttpTossOperator (외부 API)

NicepayPaymentGatewayStrategy                  NicepayGatewayInternalReceiver
  → NicepayGatewayInternalReceiver               → NicepayApiCallUseCase (Port)
                                                   → HttpNicepayOperator (외부 API)
```

이 구조 덕분에 `paymentgateway` 모듈 내부의 도메인 로직(멱등성 키 처리, HTTP 클라이언트 구현 등)이 변경되어도 `payment` 모듈에는 영향이 없다.

---

## 레이어별 역할

| 컴포넌트                             | 위치                            | 패키지 경로                                   | 역할                                      |
|----------------------------------|-------------------------------|------------------------------------------|-----------------------------------------|
| `PaymentGatewayPort`             | Application (payment)         | `payment.application.port`               | PG 기능 추상화 인터페이스. Application은 이것만 안다    |
| `InternalPaymentGatewayAdapter`  | Infrastructure (payment)      | `payment.infrastructure.internal`        | Port 구현체. Factory에 전략 선택을 위임            |
| `PaymentGatewayProperties`       | Infrastructure (payment)      | `payment.infrastructure.gateway`         | `payment.gateway.type` 설정값을 바인딩하는 설정 객체 |
| `PaymentGatewayFactory`          | Infrastructure (payment)      | `payment.infrastructure.gateway`         | `supports()` 패턴으로 설정에 맞는 Strategy 선택    |
| `PaymentGatewayStrategy`         | Infrastructure (payment)      | `payment.infrastructure.gateway`         | PG별 구현 인터페이스. `supports(type)` 메서드 포함   |
| `TossPaymentGatewayStrategy`     | Infrastructure (payment)      | `payment.infrastructure.gateway.toss`    | Toss API 호출 구현체                         |
| `NicepayPaymentGatewayStrategy`  | Infrastructure (payment)      | `payment.infrastructure.gateway.nicepay` | NicePay API 호출 구현체                      |
| `PaymentGatewayType`             | Domain (payment)              | `payment.domain.enums`                   | PG 종류를 나타내는 enum (`TOSS`, `NICEPAY`)    |
| `TossGatewayInternalReceiver`    | Presentation (paymentgateway) | `paymentgateway.presentation`            | Toss 도메인의 내부 진입점 (바운디드 컨텍스트 경계)         |
| `NicepayGatewayInternalReceiver` | Presentation (paymentgateway) | `paymentgateway.presentation`            | NicePay 도메인의 내부 진입점 (바운디드 컨텍스트 경계)      |

---

## Factory의 전략 선택 로직 — supports() 패턴

`PaymentGatewayFactory`는 Spring이 주입하는 `List<PaymentGatewayStrategy>`를 순회하며, `supports()` 메서드로 적합한 전략을 선택한다.

```java
// PaymentGatewayFactory.java
@Component
@RequiredArgsConstructor
public class PaymentGatewayFactory {

    private final List<PaymentGatewayStrategy> strategies;

    public PaymentGatewayStrategy getStrategy(PaymentGatewayType type) {
        return strategies.stream()
                .filter(strategy -> strategy.supports(type))
                .findFirst()
                .orElseThrow(() -> UnsupportedPaymentGatewayException.of(type));
    }
}
```

`InternalPaymentGatewayAdapter`는 매 호출 시 요청의 `gatewayType`으로 전략을 선택한다.
기존 레코드(gatewayType이 null)는 게이트웨이 타입 해석 시점에 설정 파일의 기본값으로 폴백한다.

```java
// InternalPaymentGatewayAdapter.java (발췌)
private PaymentGatewayType resolveGatewayType(PaymentGatewayType gatewayType) {
    return gatewayType != null ? gatewayType : properties.getType();
}
```

이 구조의 핵심은 새 전략을 추가할 때 Factory 코드를 수정할 필요가 없다는 점이다.
`PaymentGatewayStrategy`를 구현한 새 `@Component`를 등록하면, Spring이 자동으로 `strategies` 리스트에 포함시킨다.

### Factory + Registry 이중 역할

`PaymentGatewayFactory`는 GoF Factory와 Strategy Registry의 두 책임을 겸한다.

- **Registry 역할**: Spring DI가 전략으로 등록된 모든 빈을 `List<PaymentGatewayStrategy>` 로 자동 수집
- **Factory 역할**: `getStrategy(type)` 호출 시 `supports(type)` 으로 매칭되는 전략을 선택해 반환

수동 레지스트리(`Map<Type, Strategy>` 직접 관리) 대신 DI 컨테이너를 레지스트리로 활용한 결과, 새 전략 추가 시 Factory도 Registry도 손대지 않고 빈 등록만으로 끝난다.

---

## NicePay 멱등성 보상 패턴

NicePay는 Toss와 달리 `Idempotency-Key` 헤더를 지원하지 않는다. 중복 승인 시 에러코드 `2201`을 반환하며,
이를 감지하면 `tid`(= paymentKey)로 PG 상태를 재조회하여 `status==paid AND 금액 일치`를 검증한 뒤 SUCCESS로 처리한다.

| PG      | 멱등성 보장 방식                         |
|---------|-----------------------------------|
| Toss    | `Idempotency-Key` 헤더 (PG가 자체 처리)  |
| NicePay | 2201 에러 감지 → 조회 API 보상 (클라이언트 처리) |

### NicePay 에러 분류

| 에러코드                          | 분류     | 처리                                    |
|-------------------------------|--------|---------------------------------------|
| `0000`                        | 성공     | 정상 완료                                 |
| `2201`                        | 중복 승인  | 보상 조회 → 검증 후 SUCCESS                  |
| `2159`, `A246`, `A299`        | 재시도 가능 | `PaymentGatewayRetryableException`    |
| `3011`~`3014`, `2152`, `2156` | 재시도 불가 | `PaymentGatewayNonRetryableException` |

---

## 설정 — application.yml

PG 타입과 PG별 설정은 `PaymentGatewayProperties`를 통해 외부에서 주입된다.

```yaml
payment:
  gateway:
    type: TOSS                                    # PaymentGatewayType enum 값 (TOSS / NICEPAY)
    toss:
      base-url: https://api.tosspayments.com
      secret-key: ${TOSS_SECRET_KEY}
      connect-timeout: 3000
      read-timeout: 10000
    nicepay:
      base-url: https://sandbox-api.nicepay.co.kr
      secret-key: ${NICEPAY_SECRET_KEY}
```

`type` 필드의 기본값은 `TOSS`이며, `@DefaultValue("TOSS")`로 선언되어 있어 설정 누락 시에도 안전하게 동작한다.

---

## PaymentGatewayPort 메서드 시그니처

`PaymentGatewayPort`가 제공하는 4개 메서드와 각각의 용도는 다음과 같다.

| 메서드                                                                  | 반환 타입                  | 용도                                           |
|----------------------------------------------------------------------|------------------------|----------------------------------------------|
| `confirm(PaymentConfirmRequest)`                                     | `PaymentConfirmResult` | PG 승인 요청                                     |
| `cancel(PaymentCancelRequest)`                                       | `PaymentCancelResult`  | PG 취소 요청                                     |
| `getStatus(String paymentKey, PaymentGatewayType gatewayType)`       | `PaymentStatusResult`  | paymentKey 기반 상태 조회 (향후 정산/대사 용도로 예약)        |
| `getStatusByOrderId(String orderId, PaymentGatewayType gatewayType)` | `PaymentStatusResult`  | orderId 기반 상태 조회 (복구 사이클 getStatus 선행 조회 경로) |

`getStatus`, `getStatusByOrderId` 메서드는 `gatewayType` 파라미터를 받아 결제건에 기록된 PG 전략으로 조회한다.

---

## 벤더 중립 예외 체계

PG 전략은 벤더별 에러를 공통 예외로 변환한다. Application 레이어는 벤더에 무관하게 동일한 예외 타입으로 분기한다.

| 예외                                    | 용도                               |
|---------------------------------------|----------------------------------|
| `PaymentGatewayRetryableException`    | 일시적 오류, 재시도 가능 (Toss·NicePay 공통) |
| `PaymentGatewayNonRetryableException` | 영구적 오류, 재시도 불가 (Toss·NicePay 공통) |

---

## 설계 결정 요약

| 결정                                         | 대안                            | 선택 이유                                                 |
|--------------------------------------------|-------------------------------|-------------------------------------------------------|
| Port 인터페이스 분리 (헥사고날)                       | Service에서 직접 HTTP 호출          | Application 레이어의 PG 무관성 보장, 테스트 시 Fake 주입 가능          |
| Strategy 패턴 + `supports()` 메서드             | if-else / switch 분기           | OCP 준수, 새 전략 추가 시 Factory 코드 수정 불필요                   |
| Spring `List<Strategy>` 자동 주입              | 수동 Map 등록                     | `@Component`만 선언하면 자동 등록, 설정 코드 제거                    |
| `PaymentGatewayType`을 도메인 enum으로 배치        | Infrastructure에 배치            | 결제건마다 `gatewayType`을 도메인 엔티티에 기록해야 하므로 도메인 소속이 자연스러움  |
| `gatewayType` 결제건별 저장                      | 전역 설정으로 고정                    | 복구 사이클에서 결제건의 PG를 정확히 식별, 멀티 PG 동시 운영 가능              |
| InternalReceiver 바운디드 컨텍스트 경계              | 직접 Service 호출                 | 모듈 간 결합도 최소화, paymentgateway 도메인 내부 변경의 payment 전파 차단 |
| 멱등성 키를 Strategy에서 생성                       | Adapter 또는 UseCase에서 생성       | PG마다 멱등성 키 포맷이 다를 수 있으므로 전략별 제어                       |
| NicePay tid → paymentKey 매핑                | 별도 tid 필드 추가                  | 도메인 모델 변경 최소화, 기존 confirm/cancel 인터페이스 재사용            |
| NicePay 2201 보상 패턴                         | 별도 멱등성 키 관리 테이블               | NicePay가 제공하는 에러코드 활용, 추가 인프라 불필요                     |
| `UnsupportedPaymentGatewayException` 전용 예외 | 범용 `IllegalArgumentException` | 요청된 PG 타입 정보를 포함하여 디버깅 용이, 에러 코드 체계 통합                |

---

## 참고

- 블로그 포스트: [전략 패턴을 통한 결제 게이트웨이 추상화 및 확장성 확보](https://hyoguoo.github.io/blog/payment-gateway-strategy-pattern)

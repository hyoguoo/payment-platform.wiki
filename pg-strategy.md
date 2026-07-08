# 전략 패턴 기반 멀티 PG 연동

> ETC · 설계 유연성

> ⚠️ 모놀리스 시점에 작성: 현재 본문에 등장하는 클래스는 payment-service 에서 완전히 사라짐  
> 현재는 pg-service 안에서 다른 이름으로 재구성

---

## 문제 배경

결제 게이트웨이 (PG)는 시간이 지나면서 교체되거나 여러 PG를 동시에 지원할 필요가 생긴다.

```
[AS-IS]
PaymentConfirmService → TossPaymentsHttpClient  ← 구현체에 직접 의존
```

- Application 계층이 특정 PG 구현체에 직접 의존하면, PG 변경 시 비즈니스 로직 코드를 수정 필요
- 이 구조에서는 PG 교체, 다중 PG 지원, 테스트 시 PG 격리 등 모든 변경이 Application 계층에 영향을 미침

---

## 아키텍처 개요

Application 레이어는 `PaymentGatewayPort` 인터페이스에만 의존하고, Infrastructure 레이어에서 전략 패턴으로 실제 PG 구현체를 선택한다.

- Toss와 NicePay 두 전략이 구현되었으며, 결제건마다 `gatewayType`을 확인해 적합한 PG로 라우팅
- `payment` 모듈과 `paymentgateway` 모듈 사이에는 바운디드 컨텍스트 경계가 존재하여 이중 격리 구조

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
    E --> G["NicePay API 호출\nPOST /v1/payments/tid"]
    F --> H{결과}
    G --> I{결과}
    H -->|성공| J[승인 완료]
    H -->|실패| K[에러코드 분류]
    I -->|0000| J
    I -->|2201 중복| L["보상 조회\nGET /v1/payments/tid"]
    I -->|기타 에러| K
    L --> M{status=paid + 금액 일치?}
    M -->|일치| J
    M -->|불일치| N[비재시도 실패]
    K -->|재시도 가능| O[재시도]
    K -->|재시도 불가| N
```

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
    GWService ->> API: POST /v1/payments/tid
    alt 성공 (resultCode=0000)
        API -->> GWService: NicepayPaymentInfo (status=paid)
        GWService -->> Receiver: NicepayPaymentInfo
    else 중복 승인 (resultCode=2201)
        API -->> GWService: 에러 응답
        GWService ->> GWService: handleDuplicateApprovalCompensation
        GWService ->> API: GET /v1/payments/tid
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

이 설계의 격리 경계는 두 계층으로 나뉜다.

### 첫 번째 경계: Port (헥사고날 아키텍처)

`PaymentGatewayPort`는 Application 레이어와 Infrastructure 레이어를 분리하는 헥사고날 포트다.

```
payment/application/port/PaymentGatewayPort.java          ← 인터페이스
payment/infrastructure/internal/InternalPaymentGatewayAdapter.java  ← 구현체
```

`PaymentCommandUseCase`는 이 인터페이스에만 의존하므로, PG 구현 방식이 바뀌어도 유즈케이스 코드는 변경되지 않는다.

### 두 번째 경계: 바운디드 컨텍스트 (모듈 간 통신)

각 PG 전략은 `paymentgateway` 모듈에 직접 접근하지 않고, PG별 `InternalReceiver`를 경유한다.

```
[payment 모듈]                                 [paymentgateway 모듈]
TossPaymentGatewayStrategy                     TossGatewayInternalReceiver
  → TossGatewayInternalReceiver                  → TossApiCallUseCase (Port)
                                                   → HttpTossOperator (외부 API)

NicepayPaymentGatewayStrategy                  NicepayGatewayInternalReceiver
  → NicepayGatewayInternalReceiver               → NicepayApiCallUseCase (Port)
                                                   → HttpNicepayOperator (외부 API)
```

이를 통해 `paymentgateway` 모듈 내부의 도메인 로직 (멱등성 키 처리, HTTP 클라이언트 구현 등)이 변경되어도 `payment` 모듈에는 영향이 없다.

---

## Factory의 전략 선택 로직 — supports () 패턴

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

```java
// InternalPaymentGatewayAdapter.java (발췌)
private PaymentGatewayType resolveGatewayType(PaymentGatewayType gatewayType) {
    return gatewayType != null ? gatewayType : properties.getType();
}
```

이 구조는 새 전략을 추가할 때 Factory 코드를 수정할 필요가 없이, 새 `@Component`를 등록하면, Spring이 `strategies` 리스트에 자동 주입한다.

### Factory + Registry 이중 역할

`PaymentGatewayFactory`는 GoF Factory와 Strategy Registry의 두 책임을 겸한다.

- Registry 역할: Spring DI가 전략으로 등록된 모든 빈을 `List<PaymentGatewayStrategy>` 로 자동 수집
- Factory 역할: `getStrategy(type)` 호출 시 `supports(type)` 으로 매칭되는 전략을 선택해 반환

---

## NicePay 멱등성 보상 패턴

NicePay는 Toss와 달리 `Idempotency-Key` 헤더를 지원하지 않는다.

- Toss와 달리 중복 승인 시 에러코드 `2201`을 반환
- 이를 흡수 하기 위해  `tid`(= paymentKey)로 PG 상태를 재조회하여 `status==paid AND 금액 일치`를 검증한 뒤 SUCCESS로 처리

|   PG    |                 멱등성 보장 방식                 |
|:-------:|:------------------------------------------------:|
|  Toss   |     `Idempotency-Key` 헤더 (PG가 자체 처리)      |
| NicePay | 2201 에러 감지 → 조회 API 보상 (클라이언트 처리) |

### NicePay 에러 분류

|           에러코드            |    분류     |                                  처리 |
|:-----------------------------:|:-----------:|--------------------------------------:|
|            `0000`             |    성공     |                             정상 완료 |
|            `2201`             |  중복 승인  |           보상 조회 → 검증 후 SUCCESS |
|    `2159`, `A246`, `A299`     | 재시도 가능 |    `PaymentGatewayRetryableException` |
| `3011`~`3014`, `2152`, `2156` | 재시도 불가 | `PaymentGatewayNonRetryableException` |

---

## 설정 — application.yml

PG 타입과 PG별 설정은 `PaymentGatewayProperties`로 외부에서 주입된다.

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

## 참고

- 블로그 포스트: [전략 패턴을 통한 결제 게이트웨이 추상화 및 확장성 확보](https://hyoguoo.github.io/blog/payment-gateway-strategy-pattern)

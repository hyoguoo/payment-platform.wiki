# 전략 패턴 기반 PG 독립성 확보

> ETC · 설계 유연성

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

Application 레이어는 `PaymentGatewayPort` 인터페이스에만 의존하고,
Infrastructure 레이어에서 전략 패턴으로 실제 PG 구현체를 선택한다.
여기에 더해, `payment` 모듈과 `paymentgateway` 모듈 사이에는 바운디드 컨텍스트 경계가 존재하여 이중 격리 구조를 형성한다.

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
            Future["Other PG Strategy ...\n확장 가능"]
        end
    end

    subgraph "Bounded Context 경계"
        Receiver["PaymentGatewayInternalReceiver\n(paymentgateway 도메인 진입점)"]
    end

    subgraph "paymentgateway 도메인"
        GWService["PaymentGatewayService"]
        TossAPI["Toss Payments API"]
    end

    Service -->|의존| Port
    Port -.->|구현| Adapter
    Adapter -->|위임| Factory
    Factory -->|선택| Strategy
    Strategy -.->|구현| Toss
    Strategy -.->|확장 가능| Future
    Toss -->|호출| Receiver
    Receiver -->|위임| GWService
    GWService -->|HTTP| TossAPI
    style Port fill: #e1f5ff, color: #000
    style Strategy fill: #e1f5ff, color: #000
    style Adapter fill: #fff4e1, color: #000
    style Factory fill: #fff4e1, color: #000
    style Toss fill: #e8f5e9, color: #000
    style Future fill: #f5f5f5, stroke-dasharray: 5 5, color: #000
    style Receiver fill: #fce4ec, color: #000
```

---

## 호출 흐름 시퀀스

승인 요청(`confirm`)의 전체 호출 흐름을 시퀀스 다이어그램으로 표현한다.

```mermaid
sequenceDiagram
    participant UC as PaymentCommandUseCase
    participant Port as PaymentGatewayPort
    participant Adapter as InternalPaymentGatewayAdapter
    participant Props as PaymentGatewayProperties
    participant Factory as PaymentGatewayFactory
    participant Strategy as TossPaymentGatewayStrategy
    participant Receiver as PaymentGatewayInternalReceiver
    participant GWService as PaymentGatewayService
    participant API as Toss Payments API
    UC ->> Port: confirm(PaymentConfirmRequest)
    Note over UC, Port: Application Layer 경계
    Port ->> Adapter: confirm(request)
    Adapter ->> Props: getType()
    Props -->> Adapter: PaymentGatewayType.TOSS
    Adapter ->> Factory: getStrategy(TOSS)
    Factory ->> Factory: strategies.stream()<br/>.filter(s -> s.supports(TOSS))
    Factory -->> Adapter: TossPaymentGatewayStrategy
    Adapter ->> Strategy: confirm(request)
    Strategy ->> Strategy: TossConfirmGatewayCommand 생성<br/>(idempotencyKey 포함)
    Note over Strategy, Receiver: Bounded Context 경계
    Strategy ->> Receiver: confirmPayment(TossConfirmRequest)
    Receiver ->> GWService: confirmPayment(command, idempotencyKey)
    GWService ->> API: POST /v1/payments/confirm
    API -->> GWService: TossPaymentInfo
    GWService -->> Receiver: TossPaymentInfo
    Receiver -->> Strategy: TossPaymentResponse
    Strategy ->> Strategy: convertToPaymentConfirmResult()
    Strategy -->> Adapter: PaymentConfirmResult
    Adapter -->> Port: PaymentConfirmResult
    Port -->> UC: PaymentConfirmResult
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

`payment` 모듈의 `TossPaymentGatewayStrategy`는 `paymentgateway` 모듈에 직접 접근하지 않고, `PaymentGatewayInternalReceiver`를 경유한다.
이 Receiver는 `paymentgateway` 도메인의 Presentation 레이어에 위치한 내부 파사드로, HTTP 엔드포인트가 아닌 Java 메서드 호출로 동작한다.

```
[payment 모듈]                              [paymentgateway 모듈]
TossPaymentGatewayStrategy                  PaymentGatewayInternalReceiver
  → PaymentGatewayInternalReceiver            → PaymentGatewayService (Port)
                                                → TossPaymentsHttpClient (외부 API)
```

이 구조 덕분에 `paymentgateway` 모듈 내부의 도메인 로직(멱등성 키 처리, HTTP 클라이언트 구현 등)이 변경되어도 `payment` 모듈에는 영향이 없다.

---

## 레이어별 역할

| 컴포넌트                             | 위치                            | 패키지 경로                                | 역할                                        |
|----------------------------------|-------------------------------|---------------------------------------|-------------------------------------------|
| `PaymentGatewayPort`             | Application (payment)         | `payment.application.port`            | PG 기능 추상화 인터페이스. Application은 이것만 안다      |
| `InternalPaymentGatewayAdapter`  | Infrastructure (payment)      | `payment.infrastructure.internal`     | Port 구현체. Factory에 전략 선택을 위임              |
| `PaymentGatewayProperties`       | Infrastructure (payment)      | `payment.infrastructure.gateway`      | `payment.gateway.type` 설정값을 바인딩하는 설정 객체   |
| `PaymentGatewayFactory`          | Infrastructure (payment)      | `payment.infrastructure.gateway`      | `supports()` 패턴으로 설정에 맞는 Strategy 선택      |
| `PaymentGatewayStrategy`         | Infrastructure (payment)      | `payment.infrastructure.gateway`      | PG별 구현 인터페이스. `supports(type)` 메서드 포함     |
| `TossPaymentGatewayStrategy`     | Infrastructure (payment)      | `payment.infrastructure.gateway.toss` | Toss API 실제 호출 구현체                        |
| `PaymentGatewayType`             | Infrastructure (payment)      | `payment.infrastructure.gateway`      | PG 종류를 나타내는 enum (`TOSS`)                 |
| `PaymentGatewayInternalReceiver` | Presentation (paymentgateway) | `paymentgateway.presentation`         | paymentgateway 도메인의 내부 진입점 (바운디드 컨텍스트 경계) |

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

`InternalPaymentGatewayAdapter`는 매 호출 시 `PaymentGatewayProperties.getType()`으로 현재 설정된 PG 타입을 조회하고, Factory에 전달한다.

```java
// InternalPaymentGatewayAdapter.java (발췌)
void example() {
    PaymentGatewayStrategy strategy = factory.getStrategy(properties.getType());
    return strategy.confirm(request);
}
```

이 구조의 핵심은 새 전략을 추가할 때 Factory 코드를 수정할 필요가 없다는 점이다.
`PaymentGatewayStrategy`를 구현한 새 `@Component`를 등록하면, Spring이 자동으로 `strategies` 리스트에 포함시킨다.

---

## 설정 — application.yml

PG 타입과 PG별 설정은 `PaymentGatewayProperties`를 통해 외부에서 주입된다.

```yaml
payment:
  gateway:
    type: TOSS                                    # PaymentGatewayType enum 값
    toss:
      base-url: https://api.tosspayments.com      # Toss API 기본 URL
      secret-key: ${TOSS_SECRET_KEY}              # 시크릿 키 (환경변수)
      connect-timeout: 3000                       # 연결 타임아웃 (ms)
      read-timeout: 10000                         # 읽기 타임아웃 (ms)
```

`type` 필드의 기본값은 `TOSS`이며, `@DefaultValue("TOSS")`로 선언되어 있어 설정 누락 시에도 안전하게 동작한다.

---

## 새 PG 추가 시 구체적 단계

Application 레이어(`PaymentCommandUseCase` 등)는 전혀 수정하지 않는다. 변경은 Infrastructure 레이어에만 국한된다.

### 1단계: PaymentGatewayType에 새 타입 추가

```java
public enum PaymentGatewayType {
    TOSS,
    NICE    // 새 PG 추가
}
```

### 2단계: PaymentGatewayStrategy 구현체 작성

```java

@Component
@RequiredArgsConstructor
public class NicePaymentGatewayStrategy implements PaymentGatewayStrategy {

    private final NicePaymentGatewayInternalReceiver niceReceiver;

    @Override
    public boolean supports(PaymentGatewayType type) {
        return type == PaymentGatewayType.NICE;
    }

    @Override
    public PaymentConfirmResult confirm(PaymentConfirmRequest request) {
        // NICE API 호출 로직
    }

    @Override
    public PaymentCancelResult cancel(PaymentCancelRequest request) {
        // NICE API 취소 로직
    }

    @Override
    public PaymentStatusResult getStatus(String paymentKey) {
        // NICE API 상태 조회
    }

    @Override
    public PaymentStatusResult getStatusByOrderId(String orderId) {
        // NICE API orderId 기반 상태 조회
    }
}
```

### 3단계: application.yml 설정 변경

```yaml
payment:
  gateway:
    type: NICE    # TOSS → NICE 전환
    nice:
      base-url: https://api.nicepay.co.kr
      secret-key: ${NICE_SECRET_KEY}
```

### 4단계: PaymentGatewayProperties에 새 PG 설정 추가

```java

@Getter
@ConfigurationProperties(prefix = "payment.gateway")
public class PaymentGatewayProperties {

    private final PaymentGatewayType type;
    private final Toss toss;
    private final Nice nice;    // 새 PG 설정 추가
    // ...
}
```

**Factory 코드 수정 불필요** — `supports()` 패턴 덕분에 `PaymentGatewayFactory`는 변경 없이 새 전략을 자동으로 인식한다.

---

## PaymentGatewayPort 메서드 시그니처

`PaymentGatewayPort`가 제공하는 4개 메서드와 각각의 용도는 다음과 같다.

| 메서드                                  | 반환 타입                  | 용도                                           |
|--------------------------------------|------------------------|----------------------------------------------|
| `confirm(PaymentConfirmRequest)`     | `PaymentConfirmResult` | PG 승인 요청                                     |
| `cancel(PaymentCancelRequest)`       | `PaymentCancelResult`  | PG 취소 요청                                     |
| `getStatus(String paymentKey)`       | `PaymentStatusResult`  | paymentKey 기반 상태 조회 (향후 정산/대사 용도로 예약)        |
| `getStatusByOrderId(String orderId)` | `PaymentStatusResult`  | orderId 기반 상태 조회 (복구 사이클 getStatus 선행 조회 경로) |

---

## 설계 결정 요약

| 결정                                         | 대안                            | 선택 이유                                                  |
|--------------------------------------------|-------------------------------|--------------------------------------------------------|
| Port 인터페이스 분리 (헥사고날)                       | Service에서 직접 HTTP 호출          | Application 레이어의 PG 무관성 보장, 테스트 시 Fake 주입 가능           |
| Strategy 패턴 + `supports()` 메서드             | if-else / switch 분기           | OCP 준수, 새 전략 추가 시 Factory 코드 수정 불필요                    |
| Spring `List<Strategy>` 자동 주입              | 수동 Map 등록                     | `@Component`만 선언하면 자동 등록, 설정 코드 제거                     |
| `PaymentGatewayProperties`로 타입 외부화         | enum 하드코딩                     | 설정 파일 변경만으로 PG 전환 가능, 환경별 분리 용이                        |
| InternalReceiver 바운디드 컨텍스트 경계              | 직접 Service 호출                 | 모듈 간 결합도 최소화, paymentgateway 도메인 내부 변경의 payment 전파 차단  |
| 멱등성 키를 Strategy에서 생성                       | Adapter 또는 UseCase에서 생성       | PG마다 멱등성 키 포맷이 다를 수 있으므로 전략별 제어                        |
| `UnsupportedPaymentGatewayException` 전용 예외 | 범용 `IllegalArgumentException` | 요청된 PG 타입 정보를 포함하여 디버깅 용이, 에러 코드 체계 통합                 |
| `getStatusByOrderId` checked exception 선언  | 런타임 예외로 통일                    | 복구 사이클에서 retryable/non-retryable 분기를 호출부에서 명시적으로 처리 강제 |

---

## 참고

- 블로그 포스트: [전략 패턴을 통한 결제 게이트웨이 추상화 및 확장성 확보](https://hyoguoo.github.io/blog/payment-gateway-strategy-pattern)

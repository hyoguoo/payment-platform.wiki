# 전략 패턴 기반 PG 독립성 확보

> ETC · 설계 유연성

---

## 문제 배경

결제 게이트웨이(PG)는 시간이 지남에 따라 교체하거나 여러 PG를 동시에 지원해야 할 수 있다.
Application 레이어가 Toss API 구현체에 직접 의존하면, PG 변경 시 비즈니스 로직 코드를 건드려야 한다.

```
[AS-IS]
PaymentConfirmService → TossPaymentsHttpClient  ← 구현체에 직접 의존
```

---

## 전략 패턴 적용

Application 레이어는 `PaymentGatewayPort` 인터페이스에만 의존하고,
Infrastructure 레이어에서 전략 패턴으로 실제 PG 구현체를 선택한다.

```mermaid
graph TB
    subgraph "Application Layer"
        Service["PaymentConfirmService"]
        Port["PaymentGatewayPort (Interface)"]
    end

    subgraph "Infrastructure Layer"
        Adapter["InternalPaymentGatewayAdapter (Port 구현체)"]
        Factory["PaymentGatewayFactory (전략 선택)"]
        Strategy["PaymentGatewayStrategy (Interface)"]

        subgraph "Strategy Implementations"
            Toss["TossPaymentGatewayStrategy"]
            Future["Other PG Strategy ... 확장 가능"]
        end
    end

    subgraph "External"
        TossAPI["Toss Payments API"]
    end

    Service -->|의존| Port
    Port -.->|구현| Adapter
    Adapter -->|위임| Factory
    Factory -->|선택| Strategy
    Strategy -.->|구현| Toss
    Strategy -.->|확장 가능| Future
    Toss -->|호출| TossAPI
    style Port fill: #e1f5ff, color: #000
    style Strategy fill: #e1f5ff, color: #000
    style Adapter fill: #fff4e1, color: #000
    style Factory fill: #fff4e1, color: #000
    style Toss fill: #e8f5e9, color: #000
    style Future fill: #f5f5f5, stroke-dasharray: 5 5, color: #000
```

---

## 레이어별 역할

| 컴포넌트                            | 위치             | 역할                                                |
|---------------------------------|----------------|---------------------------------------------------|
| `PaymentGatewayPort`            | Application    | PG 기능 추상화 인터페이스. Application은 이것만 안다              |
| `InternalPaymentGatewayAdapter` | Infrastructure | Port 구현체. `paymentgateway` 도메인의 내부 수신자 호출         |
| `PaymentGatewayFactory`         | Infrastructure | 설정(`spring.payment.gateway-type`)에 따라 Strategy 선택 |
| `PaymentGatewayStrategy`        | Infrastructure | PG별 구현 인터페이스                                      |
| `TossPaymentGatewayStrategy`    | Infrastructure | Toss API 실제 호출 구현체                                |

---

## 새 PG 추가 시 변경 범위

```
1. TossPaymentGatewayStrategy 참고하여 NewPGStrategy 구현
2. PaymentGatewayFactory에 케이스 추가
3. PaymentGatewayType enum에 새 타입 추가
```

Application 레이어(`PaymentConfirmService`, 유즈케이스 등)는 전혀 수정하지 않는다.

---

## 참고

- 블로그 포스트: [전략 패턴을 통한 결제 게이트웨이 추상화 및 확장성 확보](https://hyoguoo.github.io/blog/payment-gateway-strategy-pattern)

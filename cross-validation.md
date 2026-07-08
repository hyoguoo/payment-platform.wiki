# 교차 검증 연동 — 안전한 결제 연동의 기초

> Phase 1 · 데이터 정합성 확립

> ⚠️ Phase 1 시점 — 이후 변경: 본 문서는 모놀리스 시점의 단일 JVM 흐름을 다룸

---

## 문제 배경

기존 토스페이먼츠 결제 플로우는 클라이언트가 Checkout부터 승인 요청까지 전 과정을 주도하여, 클라이언트가 금액이나 주문 정보를 조작해 전달해도 서버가 이를 그대로 PG에 전송할 위험이 있었다.

```
Client → (금액 조작 가능) → Server → PG
```

세 주체 (클라이언트·서버·PG) 간 교차 검증이 없으면 위변조 요청을 그대로 통과시킨다.

---

## 해결 접근법

서버 주도 흐름으로 전환해 클라이언트는 "승인 요청"만 전달하고, 서버가 PG 결제 정보를 직접 조회해 DB 주문 정보와 대조한다.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant S as Server
    participant T as PG (Toss)
    Note over C,T: 결제 시퀀스 흐름
    C ->> S: 주문 번호 생성 요청 (상품/수량/금액)
    S ->> S: 구매 요청 검증 및 DB 저장 (PaymentEvent 생성)
    S -->> C: 주문 번호 반환
    C ->> T: 결제 요청 (주문 번호/금액)
    T ->> T: 카드사 결제 인증
    T -->> C: 성공 리다이렉트 (paymentKey, orderId, amount)
    C ->> S: 결제 승인 요청 (paymentKey, orderId, amount)
    S ->> S: 결제 / 주문 정보 양방향 검증
    S ->> T: 결제 승인
    T -->> S: 승인 성공 반환
    S ->> S: DB 업데이트
    S -->> C: 성공 내역 반환
    C ->> C: 결제완료
```

---

## 금액의 신뢰 기반 — 서버 계산 원칙

클라이언트는 상품 ID와 수량만 전송하며, 금액은 서버가 직접 계산한다.

### Checkout 단계: 금액 생성

클라이언트가 전송하는 `POST /api/v1/payments/checkout` 데이터에는 금액 필드가 없으며, 상품 목록 (`productId`, `quantity`)만 포함된다.

1. 구매자 검증 — 전달된 `userId`로 사용자 존재 확인
2. 상품 가격 조회 — 상품 ID 목록으로 DB에서 가격 (`ProductInfo.price`) 조회
3. 결제 도메인 객체 생성 — `PaymentEvent` + 주문별 `PaymentOrder` 묶음 생성

서버는 `PaymentOrder` 생성 시 DB 가격 × 클라이언트 전달 수량으로 주문별 금액을 계산한다.

```java
// PaymentOrder.create()
BigDecimal totalAmount = productInfo.getPrice()
                .multiply(BigDecimal.valueOf(orderedProduct.getQuantity()));
```

- 클라이언트는 `productId`와 `quantity`만 전달하므로 가격 자체를 조작 불가
- `PaymentEvent`는 하위 `PaymentOrder`들의 금액을 합산해 총 결제 금액을 산출

```java
// PaymentEvent.getTotalAmount()
public BigDecimal getTotalAmount() {
    return paymentOrderList.stream()
            .map(PaymentOrder::getTotalAmount)
            .reduce(BigDecimal.ZERO, BigDecimal::add);
}
```

### Confirm 단계: 금액 대조

클라이언트가 PG 인증 후 전달하는 승인 요청에는 `amount`가 포함된다.

- 승인 요청에 포함된 이 금액은 PG SDK가 리다이렉트 시 전달한 값
- 서버는 이를 Checkout 시 계산해 DB에 저장한 총 결제 금액과 대조

---

## 검증 포인트 상세

승인 요청이 들어오면, 재고 감소·PG 승인 이전에 `PaymentEvent`가 직접 3가지 항목을 순차로 검증한다.

```mermaid
flowchart TD
    classDef pass fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef fail fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef check fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef action fill: #EBF5FB,color: #21618C,stroke: #3498DB
    A["승인 요청 진입"] --> B["주문 번호로\nPaymentEvent 조회"]:::action
    B --> C{"1. 구매자 ID 일치?"}:::check
    C -- " 불일치 " --> R1["INVALID_USER_ID\n거부"]:::fail
    C -- " 일치 " --> D{"2. 총 금액 일치?"}:::check
    D -- " 불일치 " --> R2["INVALID_TOTAL_AMOUNT\n거부"]:::fail
    D -- " 일치 " --> E{"3. 주문 번호 일치?"}:::check
    E -- " 불일치 " --> R3["INVALID_ORDER_ID\n거부"]:::fail
    E -- " 일치 " --> G["검증 통과\n-> 재고 감소 + PG 승인"]:::pass
```

### 검증 항목 상세

| # | 검증 항목 |                     비교 대상                      |            에러 코드            |     방어 대상      |
|:-:|:---------:|:--------------------------------------------------:|:-------------------------------:|:------------------:|
| 1 | 구매자 ID |     DB 저장 구매자 ID vs 요청에 담긴 사용자 ID     |   `INVALID_USER_ID` (E03004)    | 타인 주문 가로채기 |
| 2 |  총 금액  | Checkout 시 서버가 계산한 총액 vs 요청에 담긴 금액 | `INVALID_TOTAL_AMOUNT` (E03002) |    금액 위변조     |
| 3 | 주문 번호 |     DB 저장 주문 번호 vs 요청에 담긴 주문 번호     |   `INVALID_ORDER_ID` (E03003)   |   주문 번호 교체   |

---

## 위변조 공격 벡터와 방어 포인트

| 공격 벡터          | 시나리오                                              | 방어 포인트                                                       | 방어 계층                                      |
|--------------------|-------------------------------------------------------|-------------------------------------------------------------------|------------------------------------------------|
| 금액 위변조        | PG 리다이렉트 후 `amount` 파라미터를 낮은 값으로 변조 | DB 저장 총액과 요청 금액 비교                                     | 도메인 검증 (`PaymentEvent`)                   |
| 타인 주문 가로채기 | 다른 사용자의 `orderId`로 승인 요청 전송              | DB 저장 구매자 ID와 요청 사용자 ID 비교                           | 도메인 검증 (`PaymentEvent`)                   |
| 주문 번호 교체     | 유효한 `paymentKey`에 다른 `orderId`를 매칭           | 주문 번호 일치 검증                                               | 도메인 검증 (`PaymentEvent`)                   |
| 가격 직접 주입     | Checkout 요청에 임의 금액 포함                        | 요청 본문에 금액 필드 자체가 없음 — 서버가 DB 가격으로 계산       | 도메인 객체 생성 시 금액 산출 (`PaymentOrder`) |
| 상품 가격 조작     | 클라이언트가 가격을 직접 전달하여 할인 위장           | `ProductInfo.price`는 DB 조회 결과로만 결정, 클라이언트 입력 불가 | 상품 정보 조회 (`OrderedProductUseCase`)       |
| 수량 0 또는 음수   | 수량을 0이나 음수로 전달하여 환불 유도                | Presentation 계층 요청 검증                                       | Controller Validation                          |

---

## 검증 실패 시나리오별 처리

### 시나리오 1: 금액 위변조

사용자가 PG 리다이렉트 URL의 `amount` 파라미터를 `50000` → `100`으로 변조한 경우.

- DB 저장 총액 = 50,000 (서버가 Checkout 시 계산한 금액)
- 요청 금액 = 100 (클라이언트가 조작한 금액)
- 두 값이 불일치 → `PaymentValidException(INVALID_TOTAL_AMOUNT)` 발생
- PG 승인 요청은 실행되지 않음

### 시나리오 2: 타인 주문 가로채기

공격자 (`userId=999`)가 다른 사용자 (`buyerId=1`)의 주문 번호를 탈취하여 승인 요청을 전송한 경우.

- DB 저장 구매자 ID = 1
- 요청 사용자 ID = 999
- 두 값이 불일치 → `PaymentValidException(INVALID_USER_ID)` 발생
- 구매자 본인만 해당 주문의 승인을 요청할 수 있음

---

## 검증의 실행 위치와 트랜잭션 경계

```mermaid
flowchart LR
    classDef presentation fill: #E8EAF6,color: #283593,stroke: #5C6BC0
    classDef application fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef domain fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef infra fill: #F3E5F5,color: #4A148C,stroke: #7B1FA2
    subgraph Presentation
        A["PaymentController\n승인 요청 진입"]:::presentation
    end
    subgraph Application ["Application (@Transactional)"]
        B["OutboxAsyncConfirmService\n승인 처리 오케스트레이션"]:::application
        C["PaymentLoadUseCase\n주문 번호로 결제 이벤트 조회"]:::application
        D["PaymentTransactionCoordinator\n재고 감소 + PG 승인 트랜잭션"]:::application
    end
    subgraph Domain
        E["PaymentEvent\n승인 요청 검증"]:::domain
        F["PaymentOrder\n금액 계산"]:::domain
    end
    subgraph Infrastructure
        G["PaymentEventRepository"]:::infra
    end
    A --> B
    B --> C
    C --> G
    G --> C
    B --> E
    E -->|" 검증 통과 "| D
```

교차 검증은 `@Transactional` 경계 내에서 재고 감소 및 상태 전이 전에 실행된다.

---

## 설계 결정 요약

|                          결정                          |                                                 이유                                                  |
|:------------------------------------------------------:|:-----------------------------------------------------------------------------------------------------:|
|             클라이언트에서 금액 필드 제거              |      금액 위변조의 근본 원인 차단. 서버가 DB 가격 × 수량으로 계산하여 클라이언트 신뢰 의존 제거       |
|      승인 요청 검증을 도메인 엔티티 책임으로 배치      |  검증 로직이 도메인 규칙이므로 `PaymentEvent`에 위치. Application 계층 변경 없이 검증 항목 추가 가능  |
|          3가지 검증을 순차 실행 후 즉시 예외           |                  하나라도 실패하면 승인 자체를 차단. 부분 통과로 인한 보안 허점 방지                  |
|  Checkout 시점에 `PaymentEvent` + `PaymentOrder` 생성  |              승인 전에 서버 측 정답 데이터를 확보하여, confirm 시점에 비교 기준으로 사용              |
|            PG 조회 후 승인 (선행 조회 패턴)            |      PG에서 결제 정보를 먼저 조회하여 서버 DB와 교차 검증. 외부 장애 시 불필요한 승인 시도 방지       |
|       검증 실패 시 `PaymentValidException` 사용        |                `PaymentStatusException`(상태 전이 오류)과 구분하여 에러 원인 식별 용이                |

---

## 관련 위키

- [결제 상태 관리](state-management) — `PaymentEvent` 상태 머신과 상태 전환 가드
- [비동기 Outbox 처리](async-outbox) — confirm 이후 비동기 승인 처리 흐름
- [보상 TX](compensation-tx) — 검증 통과 후 재고 감소 실패 시 보상 처리
- [트랜잭션 범위](tx-scope) — 검증·재고 감소·상태 전이의 트랜잭션 경계
- [멱등성](idempotency) — Checkout 멱등성 키와 중복 요청 처리
- [재시도·복구](retry-recovery) — 승인 실패 후 재시도 흐름

---

## 참고

- 블로그 포스트: [토스 페이먼츠를 통한 결제 연동 시스템 구현](https://hyoguoo.github.io/blog/payment-system-with-toss/)

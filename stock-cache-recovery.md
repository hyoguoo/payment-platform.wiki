# 재고 캐시 보상 회복 — Lua 원자 실행

> 결제 결과 메시지 (`events.confirmed`) 처리 중 Redis 재고 캐시 보상 실패 시의 자동 회복 과정

> ⚠️ Phase 6 초기 시점 작성: 본문의 Lua 설계는 결제 단위 원자 처리 기준 — 현재 모델은 [상품 단위 분해](stock-gate-per-product)

---

## 사전 지식 요약

본 문서에 등장하는 약어와 용어를 짧게 정리한다.

|      용어       |                                       짧은 풀이                                        |
|:---------------:|:--------------------------------------------------------------------------------------:|
|       Lua       | Redis 안에서 단일 스레드로 실행되는 스크립트. 여러 명령을 한 번에 묶어 원자 실행 가능  |
|      SETNX      |     Redis 명령. 키가 없으면 등록(1) / 있으면 미등록(0). 처리 완료 토큰 등록에 사용     |
| INCRBY / DECRBY |                           Redis 명령. 정수 키를 증가 / 감소                            |
|    멱등 토큰    |    "이 결제는 이미 처리됐다" 표시 키. 같은 결제로 다시 들어오면 두 번째 처리를 차단    |
|     선차감      |             결제 진입 시 PG 호출 전에 Redis 재고 캐시를 미리 깎아두는 동작             |
|      보상       |        결제가 실패 / 격리되었을 때 미리 깎아둔 재고를 다시 올려서 복구하는 동작        |
|    격리 토픽    |     재시도 한도를 넘은 메시지를 옮겨두는 별도 Kafka 토픽 (Dead Letter Queue, DLQ)      |
|     오프셋      | 컨슈머가 어디까지 메시지를 처리했는지 표시하는 위치값. 커밋되면 그 메시지는 다시 안 옴 |
|       AOF       |   Redis 가 명령을 디스크 로그로 기록하는 방식. 재시작 시 그 로그를 다시 실행해 복원    |

---

## 문제 배경 - 초기 구현

결제 결과 메시지가 `FAILED` 또는 `QUARANTINED` 로 도착하면 payment-service 컨슈머는 결제 진입 시 미리 차감해둔 Redis 재고 캐시를 다시 올려서 복구해야 한다.

```java
// 기존 코드 (PaymentConfirmResultUseCase.java)
private void compensateStockCache(PaymentEvent paymentEvent, String reasonCode) {
    for (PaymentOrder order : paymentEvent.getPaymentOrderList()) {
        try {
            stockCachePort.increment(order.getProductId(), order.getQuantity());
        } catch (RuntimeException e) {
            LogFmt.error(/* ... */);  // 로깅 후 에러 삼킴
        }
    }
}
```

하지만 복구 호출이 한 건이라도 실패하면, 예외를 try/catch로 무시하고 로그만 남겨 메시지가 정상 처리된 것으로 간주된다.

### 결과

- Kafka 오프셋 정상 커밋 → 메시지 영구 사라짐
- 중복 처리 잠금이 8일까지 연장 → 같은 메시지가 다시 와도 무시
- 재고는 차감된 채 종료

```mermaid
flowchart TD
    A([결제 결과 수신 FAILED]) --> B[항목별 재고 복구 호출 반복]
    B -->|성공| C[다음 항목]
    B -->|실패| D[예외 삼킴<br/>로그만 기록]
    D --> C
    C --> F[정상 종료로 간주]
    F --> G([Kafka 오프셋 커밋])
    G --> H([재배달 와도 중복 잠금이 차단<br/>손실 영구 고착])
```

또한 선차감 중 for 문으로 상품을 개별 차감할 때, 중간에 재고 부족이 발생하면 앞서 차감된 상품들만 부분 차감 문제가 발생한다.

---

## 해결 요약

선차감 / 보상 둘 다 결제 단위로 모든 상품을 한 번에 처리하는 Lua + 멱등 토큰 으로 묶고, 실패 시 예외를 상위로 전파한다.

- Kafka 오프셋이 커밋되지 않아 메시지 소비 재시도
- 5회 재시도 후에도 안 되면 격리 토픽으로 이동

---

## 핵심 결정

|                   결정                    |                                             설명                                             |
|:-----------------------------------------:|:--------------------------------------------------------------------------------------------:|
|              선차감 Lua 강화              |             한 상품 단위 → 결제 단위로 모든 상품을 한 번에 원자 처리 + 멱등 토큰             |
|               보상 Lua 신설               |                     모든 상품을 한 번에 원자 복구 + 멱등 토큰 (8일 유지)                     |
| 호출 순서 — 보상 Lua → RDB 결제 실패 처리 |                보상을 먼저 실행하면 어느 지점에서 실패해도 재배달을 통해 회복                |
|      try/catch 와 감싸는 메서드 폐기      |        `compensateStockCache` 의 try/catch + `processMessageWithLeaseGuard` 모두 제거        |
|       Spring Kafka 에러 핸들러 위임       | `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` + 1초 간격 5회 재시도를 한 빈에 모음 |

---

## to-be 플로우

### 선차감 강화

```mermaid
flowchart TD
    A([결제 진입]) --> B[결제 이벤트 INSERT]
    B --> C["선차감 Lua 호출<br/>멱등 토큰 + 모든 상품 키"]
    C --> D{Lua 결과}
    D -->|이미 처리됨| E[두 번째 진입 차단]
    D -->|재고 부족| F[결제 실패 처리]
    D -->|성공| G[정상 차감 + 멱등 토큰 8일]
    G --> H[PG 호출 + 결제 상태 전이]
```

개별 상품 단위 차감에서 결제 단위 원자 처리하여 부분 차감 문제가 해결된다.

### 보상 회복 + Kafka 재배달

```mermaid
flowchart TD
    A([결제 결과 수신<br/>FAILED/QUARANTINED]) --> B[handle 진입]
    B --> C{이미 종결된 결제?}
    C -->|예| Z1([아무 동작 없이 종료])
    C -->|아니오| D["보상 Lua 호출<br/>결제 실패 처리 보다 먼저"]
    D --> E{결과}
    E -->|이미 처리됨| F[아무 동작 없이 종료]
    E -->|성공| G[정상 보상 + 멱등 토큰 8일]
    E -->|예외 발생| H[예외 그대로 위로 던짐]
    F --> I[결제 실패 처리 RDB 트랜잭션]
    G --> I
    I --> J([Kafka 오프셋 커밋])
    G -.->|" crash 1<br/>Lua 직후 / RDB 미반영 "| X1["재배달 시 결제는 종결 아님<br/>Lua 이미 처리됨 응답<br/>RDB 만 다시 처리되어 정합"]
    I -.->|" crash 2<br/>RDB 커밋 후 / 오프셋 미커밋 "| X2["재배달 시 결제 이미 종결<br/>아무 동작 없이 종료"]
    X1 -.-> A
    X2 -.-> A
    H --> K[Spring Kafka 에러 핸들러]
    K --> L{예외 타입}
    L -->|" 데이터 / 형식 손상<br/>MessageConversionException 등 "| N[즉시 격리 토픽으로<br/>운영자 메시지 본문 검토]
    L -->|" 일반 런타임 예외<br/>인프라 장애 포함 "| M["1초 간격, 5회 재시도 = 최대 5초"]
    M --> O{재시도 성공?}
    O -->|성공| J
    O -->|5회 실패| N
    N --> P([운영자 처리 - 별 토픽])
```

---

## 방지 시나리오

|                       시나리오                       |                                         차단                                          |
|:----------------------------------------------------:|:-------------------------------------------------------------------------------------:|
|            메시지 수신 실패 (브로커 장애)            |                              Kafka 인프라 (자연 재배달)                               |
|               처리 실패 + 오프셋 커밋                |                       예외 그대로 던짐 → 오프셋 미커밋 → 재배달                       |
| Lua 성공 후 + RDB 트랜잭션 커밋 전 죽음 (RDB 미반영) | 보상 Lua 는 멱등 토큰으로 "이미 처리됨" 응답, RDB 결제 실패 처리만 다시 시도되어 정합 |
|       RDB 커밋 후 + Kafka 오프셋 커밋 전 죽음        |  재배달 시 결제 이벤트가 이미 종결 → 시작 단계에서 아무 동작 없이 종료 → 오프셋 커밋  |
|           Kafka 파티션 재할당 중 동시 진입           | Lua 안의 토큰 등록(SETNX)이 원자라 한쪽만 성공, 다른쪽은 즉시 "이미 처리됨" 받고 종료 |
|                   Redis 일시 장애                    |          예외 그대로 던짐 → 1초 간격 5회 재시도 → 회복 또는 5초 후 격리 토픽          |
|              메시지 / 데이터 형식 손상               |               즉시 격리 토픽 (재시도 무의미) → 운영자 메시지 본문 검토                |

---

## Lua

한 결제의 여러 상품 키를 한 번에 원자적으로 묶어 처리하도록 했다.

|               책임               |                                        패턴                                        |
|:--------------------------------:|:----------------------------------------------------------------------------------:|
|   결제 진입 시 모든 상품 차감    | 멱등 토큰 등록(`decrement:done:{orderId}`) + 전 상품 재고 검증 + 한 번에 원자 차감 |
| 결제 결과 보상 시 모든 상품 복구 |         멱등 토큰 등록(`compensation:done:{orderId}`) + 한 번에 원자 복구          |

### 결제 항목 수가 많아질 때

Lua 안 명령 수는 항목 수 N 에 비례하는데 (보상 `N+2`, 선차감 `2N+2`), 단순 KV 명령만 사용하므로 정렬, 순회, 비교 등의 부하가 큰 연산이 발생하지 않는다.

- 일반 결제 (N ≤ 10) 까지는 안전: Lua 실행 시간이 일반 네트워크 지연 시간과 비슷하여 다른 클라이언트에 미치는 영향이 거의 없음
- N 이 그 이상으로 커지는 경우: 추가 개선 / 점검 필요
    - application 단에서 항목 수 상한 검증 (예: 비즈니스 상한 넘으면 reject) 으로 비정상 payload 차단
    - 대량 주문 시나리오가 비즈니스에 존재한다면 Lua 분할 / 비동기 분기 등 후속 결정 필요
    - Redis 는 Lua 실행 중 다른 명령을 블록하므로 N 이 커지면 다른 클라이언트 latency 도 같이 증가

```lua
-- stock_compensation_atomic.lua (개념)
-- KEYS = [compensation:done:{orderId}, stock:{prodA}, stock:{prodB}, ...]
-- ARGV = [8일 TTL, qtyA, qtyB, ...]

if redis.call('SETNX', KEYS[1], '1') == 0 then
    return 'ALREADY_DONE'
end
redis.call('EXPIRE', KEYS[1], ARGV[1])

for i = 2, #KEYS do
    redis.call('INCRBY', KEYS[i], ARGV[i])
end
return 'OK'
```

### 이후 — 원자성 경계를 상품 단위로 내림

위 설계는 캐시를 여러 노드로 나누는 순간 성립하지 않는다. 한 주문의 상품 키가 서로 다른 슬롯에 떨어지면 스크립트가 거부된다.

- 키를 상품 기준 해시태그로 묶어 한 상품의 키가 같은 슬롯에 모이게 재설계
- 스크립트 하나가 주던 "전부 아니면 전무"는 확정 진입 경로가 지고, 되돌리다 실패한 차감은 결제 DB에 남긴 차감 흔적 (선차감 기록)과 그것을 훑는 주기 작업이 정리
- 항목 수 N에 비례하던 스크립트 안 명령 수 문제는 사라지고, 대신 캐시 왕복이 상품 수에 비례

자세한 내용은 [재고 선차감 게이트 상품 단위 분해](stock-gate-per-product) 참고.

---

## 관련 위키

- [재고 선차감 게이트 상품 단위 분해](stock-gate-per-product) — 본 문서의 결제 단위 원자 Lua를 상품 단위로 쪼갠 현재 모델
- [보상 TX 실패 대응](compensation-tx) — RDB 트랜잭션 보상 (이전 모델, 다른 layer)
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) — 최소 한 번 전달 + 컨슈머 멱등성 일반론
- [상태 기반 복구 모델 및 재시도 로직](retry-recovery) — 재시도 정책 일반론
- [비동기 Outbox & 가상 스레드 기반 결제 플로우](async-outbox) — 본 토픽 상위 컨텍스트
- [Checkout 멱등성 보장](idempotency) — 다른 멱등성 layer (Caffeine TOCTOU)

---

## 참고

- [Spring Kafka — Annotation Error Handling](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
- [Redis — AOF Persistence](https://redis.io/docs/management/persistence/)
- [Redis — Programmability with EVAL](https://redis.io/docs/interact/programmability/eval-intro/)

# 재고 캐시 보상 회복 — Lua 원자 실행

> 🚧 **고려 중 · 작업 중** — 본 페이지 결정안은 설계 단계.  
> 본 페이지는 결제 결과 메시지(`events.confirmed`) 처리 중 Redis 재고 캐시 보상이 실패했을 때 어떻게 자동으로 회복하는지를 다룬다.

---

## 사전 지식 요약

본 문서에 등장하는 약어와 용어를 짧게 정리한다.

|       용어        |                           짧은 풀이                           |
|:---------------:|:---------------------------------------------------------:|
|       Lua       |   Redis 안에서 단일 스레드로 실행되는 스크립트. 여러 명령을 한 번에 묶어 원자 실행 가능    |
|      SETNX      |   Redis 명령. 키가 없으면 등록(1) / 있으면 미등록(0). 처리 완료 토큰 등록에 사용    |
| INCRBY / DECRBY |                  Redis 명령. 정수 키를 증가 / 감소                  |
|      멱등 토큰      |     "이 결제는 이미 처리됐다" 표시 키. 같은 결제로 다시 들어오면 두 번째 처리를 차단      |
|       선차감       |         결제 진입 시 PG 호출 전에 Redis 재고 캐시를 미리 깎아두는 동작          |
|       보상        |        결제가 실패 / 격리되었을 때 미리 깎아둔 재고를 다시 올려서 복구하는 동작         |
|      격리 토픽      | 재시도 한도를 넘은 메시지를 옮겨두는 별도 Kafka 토픽 (Dead Letter Queue, DLQ) |
|       오프셋       |     컨슈머가 어디까지 메시지를 처리했는지 표시하는 위치값. 커밋되면 그 메시지는 다시 안 옴     |
|       AOF       |    Redis 가 명령을 디스크 로그로 기록하는 방식. 재시작 시 그 로그를 다시 실행해 복원     |

---

## 문제 배경 - 초기 구현

결제 결과 메시지가 `FAILED` 또는 `QUARANTINED` 로 도착하면 payment-service 컨슈머는 결제 진입 시 미리 차감해둔 Redis 재고 캐시를 다시 올려서 복구해야 한다.
그런데 한 건이라도 복구 호출이 실패하면 — 코드가 예외를 try/catch 로 삼키면서 로그만 남기고 메시지를 정상 처리한 것으로 간주한다.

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

결과:

- Kafka 오프셋 정상 커밋 → 메시지 영구 사라짐
- 중복 처리 잠금이 8일까지 연장 → 같은 메시지가 다시 와도 무시
- 재고는 차감된 채 영구 남음 — **조용한 손실**

선차감 측에도 같은 패턴 약점이 있다. for loop 으로 한 상품씩 차감하는데 중간에 한 상품이 재고 부족이면 앞 상품들은 차감된 채 거절되어 **부분 차감** 이 남는다.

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

---

## 해결 요약

선차감 / 보상 둘 다 **결제 단위로 모든 상품을 한 번에 처리하는 Lua + 멱등 토큰** 으로 묶고, 실패 시 예외를 그대로 위로 던진다. Kafka 오프셋이 커밋되지 않아 메시지가 자연스럽게 다시 들어오고,
5회 재시도 후에도 안 되면 격리 토픽으로 옮긴다.

---

## 핵심 결정

| 결정                            | 설명                                                                                          |
|-------------------------------|---------------------------------------------------------------------------------------------|
| 선차감 Lua 강화                    | 한 상품 단위 → 결제 단위로 모든 상품을 한 번에 원자 처리 + 멱등 토큰                                                  |
| 보상 Lua 신설                     | 모든 상품을 한 번에 원자 복구 + 멱등 토큰 (8일 유지)                                                           |
| 호출 순서 — 보상 Lua → RDB 결제 실패 처리 | 반대 순서면 RDB 커밋 직후 / 보상 호출 직전 죽었을 때 재배달 시 결제가 이미 종결 상태라 보상이 누락된다. 보상을 먼저 두면 어느 지점 죽어도 재배달이 회복 |
| try/catch 와 감싸는 메서드 폐기        | `compensateStockCache` 의 try/catch + `processMessageWithLeaseGuard` 모두 제거                   |
| Spring Kafka 에러 핸들러 위임        | `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` + 1초 간격 5회 재시도를 한 빈에 모음             |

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

한 상품 단위 for loop → 결제 단위 원자 처리. 부분 차감 경쟁 자체가 사라진다.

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

## 시나리오별 막는 방법

| 시나리오                                      | 차단                                                                                     |
|-------------------------------------------|----------------------------------------------------------------------------------------|
| 메시지 수신 실패 (브로커 장애)                        | Kafka 인프라 (자연 재배달)                                                                     |
| 처리 실패 + 오프셋 커밋 (현재 손실 케이스)                | 예외 그대로 던짐 → 오프셋 미커밋 → 재배달                                                              |
| **Lua 성공 후 + RDB 트랜잭션 커밋 전 죽음 (RDB 미반영)** | 재배달 시 결제 이벤트는 아직 종결 아님 → 다시 진입. 보상 Lua 는 멱등 토큰으로 "이미 처리됨" 응답, RDB 결제 실패 처리만 다시 시도되어 정합 |
| **RDB 커밋 후 + Kafka 오프셋 커밋 전 죽음**          | 재배달 시 결제 이벤트가 이미 종결 → 시작 단계에서 아무 동작 없이 종료 → 오프셋 커밋                                     |
| 트랜잭션 롤백 + 복구 워커가 다시 끌어올림                  | 멱등 토큰이 **결제 단위(orderId)** 라 새 이벤트 UUID 와 무관하게 차단                                       |
| Kafka 파티션 재할당 중 동시 진입                     | Lua 안의 토큰 등록(SETNX)이 원자라 한쪽만 성공, 다른쪽은 즉시 "이미 처리됨" 받고 종료                                |
| Redis 일시 장애                               | 예외 그대로 던짐 → 1초 간격 5회 재시도 → 회복 또는 5초 후 격리 토픽                                            |
| 메시지 / 데이터 형식 손상                           | 즉시 격리 토픽 (재시도 무의미) → 운영자 메시지 본문 검토                                                     |

---

## Lua 도구 정책 — "결제 단위 멀티-키 원자 도구"

기존: Lua 1건(단일 상품 선차감) 만 사용 → 사용처 의미가 모호.
신규: 양쪽(선차감 + 보상) 모두 같은 패턴.

| 책임                  | 패턴                                                             |
|---------------------|----------------------------------------------------------------|
| 결제 진입 시 모든 상품 차감    | 멱등 토큰 등록(`decrement:done:{orderId}`) + 전 상품 재고 검증 + 한 번에 원자 차감 |
| 결제 결과 보상 시 모든 상품 복구 | 멱등 토큰 등록(`compensation:done:{orderId}`) + 한 번에 원자 복구           |

→ Lua = "한 결제의 여러 상품 키를 한 번에 원자적으로 묶는 도구". 다른 사용처가 등장해도 같은 패턴 재사용.

### 결제 항목 수가 많아질 때

Lua 안 명령 수는 항목 수 N 에 비례한다 (보상 `N+2`, 선차감 `2N+2`). 단순 KV 명령만 쓰므로 정렬 / 순회 / 비교 같은 무거운 연산은 없다.

**일반 결제 (N ≤ 10) 까지는 안전** — Lua 실행 시간이 일반 네트워크 latency 안에 들어가 다른 클라이언트 영향 거의 없음.

**N 이 그 이상으로 커지는 경우 — 추가 개선 / 점검 필요**:

- application 단에서 항목 수 상한 검증 (예: 비즈니스 상한 넘으면 reject) 으로 비정상 payload 차단
- 대량 주문 시나리오가 비즈니스 상 있다면 Lua 분할 / 비동기 분기 등 별 토픽 후속 결정 필요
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

---

## Spring Kafka 에러 핸들러 위임

application 코드는 try/catch 로 잡지 않고 예외를 그대로 던진다. 재시도 / 격리 토픽 정책은 한 빈(bean) 안에 모은다.

```java

@Bean
public DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafkaTemplate) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
    FixedBackOff backoff = new FixedBackOff(1000L, 5);  // 1초 간격, 5회 = 최대 5초
    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backoff);

    // 즉시 격리 토픽 — 재시도해도 같은 결과인 "데이터 / 형식 손상" 류
    handler.addNotRetryableExceptions(
            MessageConversionException.class,
            IllegalArgumentException.class,
            IllegalStateException.class
    );
    return handler;
}
```

두 가지 격리 토픽 진입 경로 — 운영자에게 다른 신호:

| 진입 경로                    | 트리거 예외                                                                                          | 운영자 액션                         |
|--------------------------|-------------------------------------------------------------------------------------------------|--------------------------------|
| 즉시 격리 토픽 (재시도 해봐야 같은 결과) | `MessageConversionException` / `IllegalArgumentException` / `IllegalStateException` 등 데이터·형식 손상 | "메시지 본문이 깨진 것 같다 → payload 검토" |
| 재시도 5회 후 격리 토픽           | 일반 런타임 예외 (Redis 연결 실패 / RDB timeout 등 인프라 장애 포함)                                               | "5초간 회복 안 됐다 → 인프라 검토"         |

격리 토픽 메시지 헤더(`kafka_dlt-original-topic` / `kafka_dlt-exception-class` 등) 가 자동 부여되어 두 경로를 헤더만 봐도 구분 가능.

#### Redis 연결 실패는 왜 즉시 격리가 아닌가

`RedisConnectionFailureException` 은 1초 떨림 / 영구 다운 / DNS 실패 / pool 고갈을 모두 같은 타입으로 wrap 한다. **예외 클래스만으로는 일시 / 영구 구분 불가능**.

즉시 격리 토픽으로 보내면 1초 떨림에도 회복 기회를 박탈한다. 5회 재시도(최대 5초)를 두면 일시 떨림은 자연 회복, 영구 다운은 5초 후 격리 토픽 — 두 케이스 모두 자연 처리. Lua 멱등 토큰이 재시도
안전성을 보장하므로 over-restore 위험 0.

### 파티션 처리 지연 인정

`events.confirmed` 의 파티션 키는 `orderId`. Kafka 의 기본 파티셔너는 키를 해시한 후 파티션 수로 나눠서 배치한다(`murmur2(key) % numPartitions`). **즉 다른
결제도 해시 결과가 같으면 같은 파티션에 들어간다**.

본 프로젝트 파티션 수 = 3 → **약 1/3 의 다른 결제가 재시도 5초 동안 처리 지연을 받는다**. 재시도 시간이 짧아(5초) 학습 가시성 안에서 수용 가능.

운영 환경에서 진짜 처리 지연 0 이 필요하면 `@RetryableTopic` (논블로킹 재시도) 으로 별 토픽을 분리할 수 있다 — 본 페이지 범위 외의 후속.

---

## Redis AOF `appendfsync=always`

Lua 안의 멱등 토큰 등록(SETNX) + 차감/복구(DECRBY/INCRBY) 는 Redis 안에서는 단일 스레드 원자 실행이다. 그러나 **Redis 가 Lua 실행 도중 죽고 + AOF 로그가 부분만 디스크에
쓰여진 경우 — 멱등 토큰만 디스크에 박히고 차감/복구는 누락되는 경쟁이 가능하다**. 재시도 시 "이미 처리됨" 으로 잘못 종료된다.

`appendfsync=always` 로 매 명령마다 즉시 디스크 동기화 — 경쟁 창 거의 0. 처리량 감소 절충 인정.

`appendfsync=everysec` (기본값) 시 최대 1초 경쟁 창 — 본 패턴은 `always` 강제.

---

## 알려진 한계

| 한계                                                           | 완화                                                            |
|--------------------------------------------------------------|---------------------------------------------------------------|
| Redis 클러스터 환경에서는 멀티-키 Lua 사용 불가 (글로벌 상품 키들이 같은 해시 슬롯 보장 안 됨) | 단일 노드 가정. 클러스터 도입 시 별 토픽                                      |
| AOF 부분 디스크 동기화 경쟁                                            | `appendfsync=always` 강제                                       |
| 멱등 토큰 8일 만료 후 재진입 경쟁                                         | 결제 이벤트 상태가 마지막 기준이라 이미 종결된 결제는 자연 차단                          |
| 격리 토픽 메시지의 운영자 처리 책임                                         | 본 페이지는 격리 토픽 발행까지. 운영자 도구(격리 토픽 조회 / 수동 재처리)는 별 토픽            |
| 파티션 처리 지연 — 트래픽 1/3 이 재시도 5초 동안 지연                           | 재시도 시간 짧게 + Lua 멱등성으로 수용. `@RetryableTopic` 으로 지연 0 가능 (별 토픽) |

---

## 설계 의의

1. **Kafka 자연 회복 채널 활용** — RDB 별도 회복 트랙 신설 안 함. 이미 있는 재배달 채널 + 격리 토픽 인프라 재사용
2. **Lua 도구 정책 확립** — 사용처가 의미를 흐리는 게 아니라 패턴을 확립
3. **중복 처리 잠금 단순화** — 두 단계 잠금(처리 시작 표시 + 처리 완료 표시)의 두 책임(동시 진입 차단 + 완료 잠금)을 Lua 멱등 토큰 + 결제 이벤트 종결 상태로 흡수
4. **조용한 손실 본질 차단** — 예외 삼킴이 아니라 예외 그대로 던지고 Kafka 가 재배달

---

## 관련 위키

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

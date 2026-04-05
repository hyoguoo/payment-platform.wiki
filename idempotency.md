# Checkout API 멱등성 보장 — TOCTOU 경쟁 조건 해결

> Phase 4 · 데이터 정합성 심화 및 중복 제어

---

## 문제 배경

UI 중복 클릭, 네트워크 재시도, 브라우저 새로고침 등으로 동일한 Checkout 요청이 짧은 시간 안에 여러 번 도달할 수 있다.
이때 `PaymentEvent`가 복수 생성되면 DB에 유효하지 않은 주문이 누적되고, 중복 결제로 이어질 수 있다.

---

## 초기 구현의 문제: TOCTOU 경쟁 조건

처음에는 "조회 후 없으면 생성" 방식으로 구현했다.

```java
// 문제 있는 구현 (의사코드)
void example() {
    IdempotencyKey key = buildKey(request);
    if (cache.getIfPresent(key) == null) {
        PaymentEvent event = createNewEvent(request);
        cache.put(key, event);
        return event;
    }
    return cache.getIfPresent(key);
}
```

이 구현은 TOCTOU(Time-Of-Check-To-Time-Of-Use) 경쟁 조건이 있다.

```
Thread A: getIfPresent("key") → null
Thread B: getIfPresent("key") → null  (A가 아직 put 하기 전)
Thread A: createNewEvent() → Event#1
Thread B: createNewEvent() → Event#2  ← 중복 생성!
Thread A: put("key", Event#1)
Thread B: put("key", Event#2)  ← Event#1 덮어씀
```

`getIfPresent`와 `put` 사이의 간격에 다른 스레드가 끼어들면 중복 생성이 발생한다.

---

## 해결: 단일 원자적 연산

Caffeine Cache의 `get(key, loader)` 메서드는 동일 키에 대해 로더가 한 번만 실행되도록 보장한다.

```mermaid
sequenceDiagram
    participant A as Thread A
    participant B as Thread B
    participant Cache as Caffeine Cache
    A ->> Cache: get("key", loader)
    Cache -->> A: (lock acquired, loader 실행 중)
    A ->> A: createEvent() → PaymentEvent#1
    B ->> Cache: get("key", loader)
    Cache -->> B: (동일 키 → lock wait)
    A ->> Cache: 결과 저장 후 lock 해제
    Cache -->> B: hit → PaymentEvent#1 반환 (loader 미실행)
    Note over Cache: ✅ 중복 생성 없음
```

이를 위해 `IdempotencyStore` 포트 계약을 `getOrCreate` 단일 메서드로 재설계했다.

```java
// 포트 인터페이스
public interface IdempotencyStore {

    PaymentEvent getOrCreate(IdempotencyKey key, Supplier<PaymentEvent> creator);
}
```

`getIfPresent + put` 두 단계를 외부에서 호출하는 구조를 허용하지 않고,
"조회 또는 생성"을 하나의 원자적 연산으로 강제한다.

---

## 캐시 만료 정책

Caffeine 캐시는 메모리 기반이므로 서버 재시작 시 상태가 초기화된다.
만료 시간(TTL)을 Checkout 세션 유효 시간에 맞게 설정하여 불필요한 메모리 점유를 방지한다.

서버 재시작 직후에는 캐시 미스로 인해 중복 요청이 DB에 도달할 수 있으며,
DB 레벨의 유니크 제약(orderId unique index)이 최종 안전망 역할을 한다.

---

## 참고

- 블로그 포스트: [Checkout API 멱등성 보장 — Caffeine 캐시와 TOCTOU 경쟁 조건 해결](https://hyoguoo.github.io/blog/checkout-idempotency)

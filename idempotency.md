# Checkout API 멱등성 보장 — TOCTOU 경쟁 조건 해결

> Phase 4 · 데이터 정합성 심화 및 중복 제어

> ⚠️ **Phase 4 시점 — 이후 진화함**: 본문은 모놀리스 시점 Caffeine 로컬 캐시 기반 멱등성을 다룬다. MSA 분리 후 `IdempotencyStoreRedisAdapter` 로 어댑터 교체되어 Redis 분산 store 로 전환 (`Idempotency-Key` 헤더 기반). 단일 인스턴스 → 다중 인스턴스 멱등 보장. 메시지 dedupe / 멱등 소비 전반은 [message-delivery-and-dedupe](message-delivery-and-dedupe) 참고.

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

    IdempotencyResult<CheckoutResult> getOrCreate(String key, Supplier<CheckoutResult> creator);
}
```

`getIfPresent + put` 두 단계를 외부에서 호출하는 구조를 허용하지 않고,
"조회 또는 생성"을 하나의 원자적 연산으로 강제한다.

---

## 포트/어댑터 구현 상세

### 헥사고날 레이어 매핑

| 레이어                      | 클래스                          | 역할                                               |
|--------------------------|------------------------------|--------------------------------------------------|
| Port (application)       | `IdempotencyStore`           | `getOrCreate` 단일 메서드 계약 정의                       |
| Adapter (infrastructure) | `IdempotencyStoreImpl`       | Caffeine `Cache.get(key, loader)` 위임             |
| DTO (application)        | `IdempotencyResult<T>`       | hit/miss 판별 + 결과 값 래핑                            |
| Application              | `IdempotencyKeyHasher`       | userId + 상품 목록 → SHA-256 해시 키 생성                 |
| Application              | `PaymentCheckoutServiceImpl` | 멱등성 스토어를 사용하는 Checkout 유스케이스                     |
| Test Double              | `FakeIdempotencyStore`       | `ConcurrentHashMap.computeIfAbsent` 기반 테스트용 Fake |
| Config                   | `IdempotencyProperties`      | `application.yml`에서 캐시 크기·TTL 주입                 |

### IdempotencyResult — hit/miss 판별

`IdempotencyStoreImpl`은 loader 실행 여부를 `boolean[] loaderCalled` 플래그로 추적하여,
결과가 캐시 히트인지 신규 생성인지를 `IdempotencyResult`로 구분한다.

```java
// IdempotencyStoreImpl.getOrCreate
public IdempotencyResult<CheckoutResult> getOrCreate(String key, Supplier<CheckoutResult> creator) {
    boolean[] loaderCalled = {false};
    CheckoutResult result = cache.get(key, k -> {
        loaderCalled[0] = true;
        return creator.get();
    });
    return loaderCalled[0] ? IdempotencyResult.miss(result) : IdempotencyResult.hit(result);
}
```

`IdempotencyResult.hit()`이면 `isDuplicate() == true`로, 클라이언트에 중복 요청임을 알린다.

### 멱등성 키 생성 — IdempotencyKeyHasher

클라이언트가 멱등성 키를 직접 제공하지 않으면, `IdempotencyKeyHasher`가 `userId + 상품 목록`을 정규화하여 SHA-256 해시를 생성한다.
상품 목록은 `productId` 기준으로 정렬 후 직렬화하므로, 요청 순서가 달라도 동일 키가 산출된다.

```java
// IdempotencyKeyHasher.hash
String raw = userId + ":" + products.stream()
                .sorted(Comparator.comparingLong(OrderedProduct::getProductId))
                .map(p -> p.getProductId() + "x" + p.getQuantity())
                .collect(Collectors.joining(","));
// → SHA-256 해시
```

---

## Caffeine `get(key, loader)` 내부 동작 원리

Caffeine의 `get(key, loader)` 메서드가 원자적으로 동작하는 핵심은 per-key lock 메커니즘에 있다.

```mermaid
flowchart TD
    classDef action fill: #EBF5FB, color: #21618C, stroke: #3498DB
    classDef check fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef success fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef wait fill: #FADBD8, color: #7B241C, stroke: #E74C3C
    A["cache.get(key, loader) 호출"]:::action --> B{"키에 대한\n엔트리 존재?"}:::check
    B -->|" YES "| C["캐시된 값 즉시 반환"]:::success
    B -->|" NO "| D["해당 키의 해시 버킷에\nCAS로 placeholder 삽입"]:::action
    D --> E{"placeholder\n삽입 성공?"}:::check
    E -->|" YES (최초 스레드) "| F["loader.apply(key) 실행"]:::action
    E -->|" NO (후속 스레드) "| G["placeholder의\nCompletableFuture 대기"]:::wait
    F --> H["결과 값으로\nplaceholder 교체"]:::action
    H --> I["대기 중인 스레드에\n결과 전파"]:::action
    I --> J["모든 스레드에\n동일한 값 반환"]:::success
    G --> J
```

동작 순서:

1. 첫 번째 스레드가 `get(key, loader)`를 호출하면 해시 테이블에 placeholder 노드를 CAS(Compare-And-Swap)로 삽입한다.
2. CAS에 성공한 스레드만 loader를 실행한다. 이때 전역 락이 아닌 해당 키의 해시 버킷 단위로만 경합이 발생하므로, 서로 다른 키에 대한 요청은 병렬로 처리된다.
3. 같은 키로 동시에 진입한 후속 스레드는 이미 존재하는 placeholder를 발견하고, loader 완료까지 대기한다.
4. loader가 완료되면 placeholder가 실제 값으로 교체되고, 대기 중인 모든 스레드에 동일한 결과가 전파된다.

이 per-key lock 방식 덕분에 `synchronized` 블록이나 `ReentrantLock` 없이도 동일 키에 대한 원자적 조회-생성이 보장되며, 서로 다른 키 간에는 불필요한 직렬화가 발생하지 않는다.

---

## Checkout 흐름에서의 사용 패턴

`PaymentCheckoutServiceImpl.checkout()`은 다음 순서로 멱등성 보장을 수행한다.

1. `resolveIdempotencyKey()` — 클라이언트 제공 키가 있으면 그대로 사용, 없으면 `IdempotencyKeyHasher`로 해시 생성
2. `idempotencyStore.getOrCreate(key, () -> createCheckoutResult(command))` — 캐시 히트 시 기존 결과 반환, 미스 시 `PaymentEvent` 생성
3. `IdempotencyResult.isDuplicate()` 값을 `CheckoutResult.isDuplicate`에 포함하여 응답

```java
// PaymentCheckoutServiceImpl.checkout
String idempotencyKey = resolveIdempotencyKey(checkoutCommand);
IdempotencyResult<CheckoutResult> idempotencyResult = idempotencyStore.getOrCreate(
        idempotencyKey,
        () -> createCheckoutResult(checkoutCommand)
);
```

---

## 캐시 만료 정책 및 설정

Caffeine 캐시는 메모리 기반이므로 항목 수와 생존 시간을 제한해야 한다. `IdempotencyProperties`를 통해 `application.yml`에서 설정을 주입받는다.

### 설정 항목

```yaml
payment:
  idempotency:
    maximum-size: 10000              # 캐시 최대 항목 수
    expire-after-write-seconds: 10   # TTL (초)
```

| 설정                           | 기본값    | 의미                                 |
|------------------------------|--------|------------------------------------|
| `maximum-size`               | 10,000 | 캐시에 보관할 최대 키 수. 초과 시 LRU 기반 퇴출     |
| `expire-after-write-seconds` | 10     | 항목 생성 후 TTL. Checkout 세션 유효 시간에 맞춤 |

TTL을 Checkout 세션 유효 시간에 맞게 설정하여, 결제 창에서 중복 클릭이 발생할 수 있는 구간만 커버하고 불필요한 메모리 점유를 방지한다.

---

## 설계 결정 요약

| 결정                              | 대안                        | 채택 이유                                                                 |
|---------------------------------|---------------------------|-----------------------------------------------------------------------|
| Caffeine 로컬 캐시                  | Redis 분산 캐시               | 단일 서버 환경에서 네트워크 홉 없이 ns 단위 응답. 분산 환경 전환 시 포트 인터페이스만 교체하면 됨            |
| DB 기반 멱등성 (SELECT FOR UPDATE)   | —                         | 매 요청마다 DB 라운드트립 + 행 잠금 비용 발생. 캐시로 대부분 흡수하고 DB는 안전망으로만 활용              |
| `getOrCreate` 단일 메서드            | `getIfPresent` + `put` 분리 | 분리 시 TOCTOU 경쟁 조건이 호출자 책임이 됨. 단일 메서드로 원자성을 포트 계약에서 강제                 |
| `IdempotencyResult` hit/miss 래핑 | boolean 반환                | 캐시 히트 여부와 결과 값을 하나의 객체로 전달. 호출자가 `isDuplicate` 필드로 클라이언트에 중복 여부 전파 가능 |
| SHA-256 해시 키 생성                 | 요청 필드 직접 연결               | 키 길이 고정(64자), 상품 순서 무관 동일 키 보장, 개인정보 비식별화                             |
| `expire-after-write` TTL 10초    | `expire-after-access`     | 마지막 접근 기준이면 반복 조회로 캐시가 영구 유지될 위험. 생성 기준 TTL이 Checkout 세션 유효 시간과 일치    |
| DB `orderId` 유니크 제약 안전망         | 캐시 단독 의존                  | 캐시 만료·서버 재시작 시 중복 방지 불가. DB 제약으로 최종 방어선 확보                            |

---

## 관련 위키

- [결제 상태 관리](state-management) — `PaymentEvent` 상태 머신과 복구 체계
- [비동기 결제 처리](async-outbox) — Outbox 패턴과 비동기 승인 흐름
- [재시도/복구](retry-recovery) — 재시도 정책과 복구 사이클
- [보상 트랜잭션](compensation-tx) — 재고 복구 가드와 보상 처리
- [트랜잭션 범위](tx-scope) — Checkout/Confirm 트랜잭션 경계

---

## 참고

- 블로그 포스트: [Checkout API 멱등성 보장 — Caffeine 캐시와 TOCTOU 경쟁 조건 해결](https://hyoguoo.github.io/blog/checkout-idempotency)

# Checkout API 멱등성 보장 — TOCTOU 경쟁 조건 해결

> Phase 4 · 데이터 정합성 심화 및 중복 제어

> ⚠️ **Phase 4 시점 — 이후 변화**: 본문은 모놀리스 시점 Caffeine 로컬 캐시 기반 멱등성을 다룬다.  
> MSA 분리 후 어댑터를 Redis 분산 store로 교체했으나, **포트 계약과 원자성 원칙은 그대로** 유지된다 (`Idempotency-Key` 헤더 기반).  
> 메시지 dedupe / 멱등 소비 전반은 [message-delivery-and-dedupe](message-delivery-and-dedupe) 참고.

---

## 문제 배경

UI 중복 클릭, 네트워크 재시도, 브라우저 새로고침 등으로 동일한 Checkout 요청이 짧은 시간 안에 여러 번 도달할 수 있다.
이때 `PaymentEvent`가 복수 생성되면 DB에 유효하지 않은 주문이 누적되고, 중복 결제로 이어질 수 있다.

---

## 초기 구현의 문제: TOCTOU 경쟁 조건

초기에는 "조회 후 없으면 생성" 방식으로 구현했다 — **조회와 생성을 호출자가 두 단계로 조립**하는 구조였다.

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
Thread A: 조회 → 없음
Thread B: 조회 → 없음 (A가 아직 저장하기 전)
Thread A: 결제 이벤트 #1 생성
Thread B: 결제 이벤트 #2 생성 ← 중복 생성
Thread A: 캐시 저장 (#1)
Thread B: 캐시 저장 (#2) ← #1 덮어씀
```

조회와 저장 사이의 간격에 다른 스레드가 끼어들면 중복 결제 이벤트가 만들어진다.
**원자성 책임을 호출자에게 맡긴 구조 자체가 문제**다 — 모든 호출자가 동일한 락 패턴을 반복 구현해야 하고, 한 곳이라도 빠뜨리면 TOCTOU가 살아난다.

---

## 해결: 포트 계약으로 원자성 강제

조회와 생성을 호출자가 조립하지 못하게 하고, **하나의 원자적 연산**으로 포트 계약에서 강제했다.
Caffeine Cache의 `get(key, loader)` 메서드는 동일 키에 대해 loader가 한 번만 실행되도록 보장한다.

```mermaid
sequenceDiagram
    participant A as Thread A
    participant B as Thread B
    participant Cache as Caffeine Cache
    A ->> Cache: get("key", loader)
    Cache -->> A: (락 획득, loader 실행 중)
    A ->> A: createEvent() → PaymentEvent#1
    B ->> Cache: get("key", loader)
    Cache -->> B: (동일 키 → 락 대기)
    A ->> Cache: 결과 저장 후 락 해제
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

조회와 저장을 분리해 호출하는 구조를 아예 허용하지 않는다.
호출자는 **"이 키로 결과를 한 번만 만든다"** 는 의도만 표현하고, 락의 정확성은 어댑터가 책임진다.
어댑터 구현이 Caffeine → Redis로 바뀌어도, 테스트용 Fake가 `ConcurrentHashMap.computeIfAbsent`로 대체돼도 멱등성 의미는 동일하게 유지된다.

### 핵심 원칙 — 멱등성은 호출자에게 맡기지 않는다

| 위치             | 잘못된 책임 분배           | 올바른 책임 분배               |
|----------------|---------------------|-------------------------|
| 포트 계약          | 조회 / 저장을 별도 메서드로 노출 | 단일 원자 연산만 노출 (조회 또는 생성) |
| 호출자 (use case) | 락·재조회·중복 검사를 직접 조립  | 의도만 표현 — "키로 결과 1회 생성"  |
| 어댑터 (인프라)      | 단순 위임자              | 원자성 보장의 실제 주체           |

원자성 의무를 포트 계약에서 강제하면, 모든 호출자가 자동으로 안전해진다 — TOCTOU는 더 이상 호출자의 코드 리뷰 항목이 아니라 어댑터 구현 검증 항목이 된다.

---

## 포트/어댑터 구현 상세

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

Caffeine의 `get(key, loader)` 메서드가 원자적으로 동작하는 핵심은 키 단위 락 메커니즘에 있다.

```mermaid
flowchart TD
    classDef action fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef check fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef success fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef wait fill: #FADBD8,color: #7B241C,stroke: #E74C3C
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

1. 첫 번째 스레드가 `get(key, loader)`를 호출하면 해시 테이블에 placeholder 노드를 CAS(Compare-And-Swap)로 삽입한다.
2. CAS에 성공한 스레드만 loader를 실행한다. 이때 전역 락이 아닌 해당 키의 해시 버킷 단위로만 경합이 발생하므로, 서로 다른 키에 대한 요청은 병렬로 처리된다.
3. 같은 키로 동시에 진입한 후속 스레드는 이미 존재하는 placeholder를 발견하고, loader 완료까지 대기한다.
4. loader가 완료되면 placeholder가 실제 값으로 교체되고, 대기 중인 모든 스레드에 동일한 결과가 전파된다.

이 키 단위 락 방식 덕분에 `synchronized` 블록이나 `ReentrantLock` 없이도 동일 키에 대한 원자적 조회-생성이 보장되며, 서로 다른 키 간에는 불필요한 직렬화가 발생하지 않는다.

---

## 왜 블로킹(block-and-share)인가 — 사용자 경험 관점

후속 요청을 기다리게 하는 대신 즉시 에러(예: 409 Conflict)로 응답하는 **fail-fast 설계**도 가능하지만, 블로킹을 선택한 근거는 사용자 경험에 있다.

### 사용자는 두 번째 응답을 본다

UI 중복 클릭 / 네트워크 재시도 / 브라우저 새로고침 상황에서 사용자가 보통 **화면에서 인지하는 응답은 두 번째 요청의 응답**이다.

| 후속 요청 처리 방식               | 사용자가 받는 두 번째 응답 | UX 결과                                           |
|---------------------------|-----------------|-------------------------------------------------|
| **블로킹 (block-and-share)** | 첫 요청과 동일한 정상 결과 | 클릭 횟수와 무관하게 결과 동일 — race가 사용자에게 보이지 않음          |
| Fail-fast (409 / 에러)      | 에러 응답           | 정상 처리 중인데 사용자는 실패로 인지 → 다시 시도 → 추가 race 유발 가능   |
| Skip (빈 응답 / null)        | 결과 없음           | "결제됐나?" 의심 → 새로고침·재클릭으로 race 증폭, 결제 상태 확인 부담 발생 |

### 비용 계산

블로킹의 부담은 후속 스레드를 짧게 점유하는 것뿐이기 때문에, 치명적이지 않다고 판단했다.

- **대기 시간**: 첫 요청의 결제 이벤트 생성 시간에 한정 (DB write 포함 수십 ms 수준)
- **서버 자원**: 락 대기 스레드는 CPU를 쓰지 않고 블로킹 큐에서 await — 동시성 폭주 위험 낮음
- **사용자 인지 지연**: 사실상 0 — 두 번째 응답이 첫 응답과 거의 동시에 도착

반대로 fail-fast는 사용자가 에러를 보고 다시 시도할 때마다 추가 round-trip이 발생 할 수 있는 것도 방지할 수 있다고 판단했다.

---

## Checkout 흐름에서의 사용 패턴

Checkout 유스케이스가 멱등성 스토어를 사용하는 흐름은 단순하다.

1. **키 해석**: 클라이언트가 멱등성 키를 명시했으면 그대로, 없으면 `IdempotencyKeyHasher`가 (userId + 정렬된 상품 목록)에서 해시 키를 산출
2. **단일 원자 연산**: 멱등성 스토어에 키와 생성 함수(결제 이벤트 생성 람다)를 함께 넘겨, 캐시 히트면 기존 결과를 그대로 받고 미스면 함수가 1회만 실행되어 새 결과를 받음
3. **응답 마킹**: hit/miss 정보를 `CheckoutResult`의 중복 여부 필드로 옮겨 클라이언트에 전달

```java
// PaymentCheckoutServiceImpl.checkout
String idempotencyKey = resolveIdempotencyKey(checkoutCommand);
IdempotencyResult<CheckoutResult> idempotencyResult = idempotencyStore.getOrCreate(
        idempotencyKey,
        () -> createCheckoutResult(checkoutCommand)
);
```

호출자 코드에는 락도, 재조회도, 중복 검사도 없게 된다.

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

### 수치 정당화

두 값은 UI 클릭 윈도우 가정에서 함께 결정된다.

|              수치              |   값   |                                                                      근거                                                                       |
|:----------------------------:|:-----:|:---------------------------------------------------------------------------------------------------------------------------------------------:|
|        `maximum-size`        | 10000 |                                TTL 10초 안에 동시 활성 checkout 키 수의 안전 마진. 너무 작으면 정상 키도 LRU 퇴출되어 멱등 깨짐, 너무 크면 메모리 누적                                |
| `expire-after-write-seconds` |  10   | 사용자가 checkout 화면에서 머무는 합리적 시간 — UI 클릭 지연 / 네트워크 jitter / 새로고침 모두 흡수. 너무 짧으면 정상 재요청도 새 PaymentEvent 생성 → 중복 결제 위험, 너무 길면 메모리 누적 + 의도된 재요청까지 차단 |

TTL 이 흔들리면 `maximum-size` 도 재산정 대상이다.
캐시 만료 정책 자체 (`expire-after-write` vs `expire-after-access`) 의 선택 사유는 아래 설계 결정 요약 표 참조.

---

## 설계 결정 요약

| 결정                              | 대안                     | 채택 이유                                                                            |
|---------------------------------|------------------------|----------------------------------------------------------------------------------|
| Caffeine 로컬 캐시                  | Redis 분산 캐시            | 단일 서버 환경에서 네트워크 홉 없이 ns 단위 응답. 분산 환경 전환 시 포트 어댑터만 교체하면 됨                         |
| DB 기반 멱등성 (행 잠금)                | —                      | 매 요청마다 DB 라운드트립 + 행 잠금 비용 발생. 캐시로 대부분 흡수하고 DB는 안전망으로만 활용                         |
| 원자적 단일 메서드(`getOrCreate`)       | 조회 / 저장 두 메서드 분리       | 분리 시 TOCTOU 경쟁 조건이 호출자 책임으로 새어 나옴. 단일 메서드로 원자성을 포트 계약에서 강제                       |
| 후속 요청 블로킹 (block-and-share)     | Fail-fast (409) / Skip | 사용자가 화면에서 보는 건 두 번째 응답 — 정상 결과를 돌려줘야 race가 보이지 않음. 락 대기는 수십 ms 수준이고 CPU도 점유하지 않음 |
| `IdempotencyResult` hit/miss 래핑 | boolean 반환             | 캐시 히트 여부와 결과 값을 하나의 객체로 전달해, 호출자가 클라이언트에 중복 여부를 그대로 전파 가능                        |
| SHA-256 해시 키 생성                 | 요청 필드 직접 연결            | 키 길이 고정(64자), 상품 순서 무관 동일 키 보장, 개인정보 비식별화                                        |
| `expire-after-write` TTL 10초    | `expire-after-access`  | 마지막 접근 기준이면 반복 조회로 캐시가 영구 유지될 위험. 생성 기준 TTL이 Checkout 세션 유효 시간과 일치               |
| DB `orderId` 유니크 제약 안전망         | 캐시 단독 의존               | 캐시 만료·서버 재시작 시 중복 방지 불가. DB 제약으로 최종 방어선 확보                                       |

---

## 관련 위키

- [결제 상태 관리](state-management) — `PaymentEvent` 상태 머신과 복구 체계
- [비동기 결제 처리](async-outbox) — Outbox 패턴과 비동기 승인 흐름
- [재시도/복구](retry-recovery) — 재시도 정책과 복구 사이클
- [보상 TX](compensation-tx) — 재고 복구 가드와 보상 처리
- [트랜잭션 범위](tx-scope) — Checkout/Confirm 트랜잭션 경계

---

## 참고

- 블로그 포스트: [Checkout API 멱등성 보장 — Caffeine 캐시와 TOCTOU 경쟁 조건 해결](https://hyoguoo.github.io/blog/checkout-idempotency)

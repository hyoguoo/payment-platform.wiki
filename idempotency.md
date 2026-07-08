# Checkout API 멱등성 보장 — TOCTOU 경쟁 조건 해결

> Phase 4 · 데이터 정합성 심화 및 중복 제어

> ⚠️ Phase 4 시점 — 이후 변화: 본문은 모놀리스 시점 Caffeine 로컬 캐시 기반 멱등성을 다룸  
> MSA 분리 후 어댑터를 Redis 분산 store로 교체했으나, 작동 방식은 그대로 유지
---

## 문제 배경

UI 중복 클릭, 네트워크 재시도, 브라우저 새로고침 등으로 동일한 Checkout 요청이 짧은 시간 안에 여러 번 들어올 수 있다.

---

## 초기 구현의 문제: TOCTOU 경쟁 조건

초기에는 "조회 후 없으면 생성" 방식으로 구현했다 — 조회와 생성을 호출자가 두 단계로 조립하는 구조였다.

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

이 구현은 TOCTOU (Time-Of-Check-To-Time-Of-Use) 경쟁 조건이 있다.

```
Thread A: 조회 → 없음
Thread B: 조회 → 없음 (A가 아직 저장하기 전)
Thread A: 결제 이벤트 #1 생성
Thread B: 결제 이벤트 #2 생성 ← 중복 생성
Thread A: 캐시 저장 (#1)
Thread B: 캐시 저장 (#2) ← #1 덮어씀
```

조회와 저장 사이의 간극에 다른 스레드가 개입하면 결제 이벤트가 중복 생성된다.

---

## 해결: 포트 계약으로 원자성 강제

조회와 생성을 호출자가 조립하지 못하게 하고, 하나의 원자적 연산으로 포트 계약에서 강제했다.

```mermaid
sequenceDiagram
    participant A as Thread A
    participant B as Thread B
    participant Cache as Caffeine Cache
    A ->> Cache: get("key", loader)
    Cache -->> A: (락 획득, loader 실행 중)
    A ->> A: createEvent() -> PaymentEvent#1
    B ->> Cache: get("key", loader)
    Cache -->> B: (동일 키 -> 락 대기)
    A ->> Cache: 결과 저장 후 락 해제
    Cache -->> B: hit -> PaymentEvent#1 반환 (loader 미실행)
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

- 호출자는 단일 생성 의도만 나타내며, 락 관리는 어댑터가 담당
- 어댑터 구현이 Caffeine → Redis로 바뀌어도, 테스트용 Fake가 `ConcurrentHashMap.computeIfAbsent`로 대체돼도 멱등성 의미는 동일하게 유지

### 핵심 원칙 — 멱등성은 호출자에게 맡기지 않는다

|       위치        |         잘못된 책임 분배         |            올바른 책임 분배            |
|:-----------------:|:--------------------------------:|:--------------------------------------:|
|     포트 계약     | 조회 / 저장을 별도 메서드로 노출 | 단일 원자 연산만 노출 (조회 또는 생성) |
| 호출자 (use case) | 락·재조회·중복 검사를 직접 조립  |   의도만 표현 — "키로 결과 1회 생성"   |
|  어댑터 (인프라)  |           단순 위임자            |        원자성 보장의 실제 주체         |

원자성 의무를 포트 계약으로 강제하면 모든 호출자가 기본적으로 안전성을 확보하며, TOCTOU는 호출자 코드의 리뷰 대상에서 어댑터 구현 검증 대상으로 전환된다.

---

## 포트/어댑터 구현 상세

### IdempotencyResult — hit/miss 판별

loader 실행 여부를 `boolean[] loaderCalled` 플래그로 추적하여, 결과가 캐시 히트인지 신규 생성인지를 `IdempotencyResult`로 구분한다.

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

캐시 히트 결과 (`IdempotencyResult.hit()`)면 클라이언트에 중복 요청임을 알린다 (`isDuplicate() == true`).

### 멱등성 키 생성 — IdempotencyKeyHasher

클라이언트가 멱등성 키를 직접 제공하지 않으면, `userId + 상품 목록`을 정규화하여 SHA-256 해시를 생성한다.

- 상품 목록은 `productId` 기준으로 정렬 후 직렬화
- 결과적으로 요청 순서가 달라도 동일 키가 산출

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

1. 첫 번째 스레드가 `get(key, loader)`를 호출하면 해시 테이블에 placeholder 노드를 CAS (Compare-And-Swap)로 삽입
2. CAS에 성공한 스레드만 loader를 실행한다. 이때 전역 락이 아닌 해당 키의 해시 버킷 단위로만 경합이 발생하므로, 서로 다른 키에 대한 요청은 병렬로 처리
3. 같은 키로 동시에 진입한 후속 스레드는 이미 존재하는 placeholder를 발견하고, loader 완료까지 대기
4. loader가 완료되면 placeholder가 실제 값으로 교체되고, 대기 중인 모든 스레드에 동일한 결과가 전파

이 키 단위 락 방식 덕분에 synchronized 블록이나 ReentrantLock 없이도 동일 키의 원자적 조회와 생성을 보장하고, 서로 다른 키 사이의 불필요한 직렬화를 막을 수 있다.

---

## 블로킹 허용 이유

후속 요청을 기다리게 하는 대신 즉시 에러 (예: 409 Conflict)로 응답하는 fail-fast 설계도 가능하지만, 블로킹을 선택한 근거는 사용자 경험에 있다.

### 사용자는 두 번째 응답을 본다

UI 중복 클릭 / 네트워크 재시도 / 브라우저 새로고침 상황에서 사용자가 보통 화면에서 인지하는 응답은 두 번째 요청의 응답이다.

|   후속 요청 처리 방식    | 사용자가 받는 두 번째 응답 |                                  UX 결과                                   |
|:------------------------:|:--------------------------:|:--------------------------------------------------------------------------:|
| 블로킹 (block-and-share) | 첫 요청과 동일한 정상 결과 |       클릭 횟수와 무관하게 결과 동일 — race가 사용자에게 보이지 않음       |
|  Fail-fast (409 / 에러)  |         에러 응답          |  정상 처리 중인데 사용자는 실패로 인지 → 다시 시도 → 추가 race 유발 가능   |
|  Skip (빈 응답 / null)   |         결과 없음          | "결제됐나?" 의심 → 새로고침·재클릭으로 race 증폭, 결제 상태 확인 부담 발생 |

### 비용 계산

블로킹의 부담은 후속 스레드를 짧게 점유하는 것뿐이기 때문에, 치명적이지 않다고 판단했다.

- 대기 시간: 첫 요청의 결제 이벤트 생성 시간에 한정 (DB write 포함 수십 ms 수준)
- 서버 자원: 락 대기 스레드는 CPU를 쓰지 않고 블로킹 큐에서 await — 동시성 폭주 위험 낮음
- 사용자 인지 지연: 두 번째 응답이 첫 응답과 거의 동시에 도착 예상

반대로 fail-fast 방식에서 사용자가 에러를 확인하고 다시 시도할 때 발생하는 추가 round-trip 문제도 방지할 수 있다고 판단했다.

---

## Checkout 흐름에서의 사용 패턴

Checkout 유스케이스가 멱등성 스토어를 사용하는 흐름은 단순하다.

1. 키 해석: 클라이언트가 멱등성 키를 명시했으면 그대로, 없으면 `IdempotencyKeyHasher`가 (userId + 정렬된 상품 목록)에서 해시 키를 산출
2. 단일 원자 연산: 멱등성 스토어에 키와 생성 함수 (결제 이벤트 생성 람다)를 함께 넘겨, 캐시 히트면 기존 결과를 그대로 받고 미스면 함수가 1회만 실행되어 새 결과를 받음
3. 응답 마킹: hit/miss 정보를 `CheckoutResult`의 중복 여부 필드로 옮겨 클라이언트에 전달

```java
// PaymentCheckoutServiceImpl.checkout
String idempotencyKey = resolveIdempotencyKey(checkoutCommand);
IdempotencyResult<CheckoutResult> idempotencyResult = idempotencyStore.getOrCreate(
        idempotencyKey,
        () -> createCheckoutResult(checkoutCommand)
);
```

호출자 코드에서 락, 재조회, 중복 검사가 모두 사라진다.

---

## 캐시 만료 정책 및 설정

Caffeine 캐시는 메모리 기반이므로 항목 수와 생존 시간을 제한해야 한다.

### 설정 항목

```yaml
payment:
  idempotency:
    maximum-size: 10000              # 캐시 최대 항목 수
    expire-after-write-seconds: 300   # TTL (초)
```

|             설정             | 기본값 |                       의미                       |
|:----------------------------:|:------:|:------------------------------------------------:|
|        `maximum-size`        | 10,000 | 캐시에 보관할 최대 키 수. 초과 시 LRU 기반 퇴출  |
| `expire-after-write-seconds` |  300   | 항목 생성 후 TTL. Checkout 세션 유효 시간에 맞춤 |

---

## 설계 결정 요약

|                결정                |            대안            |                                                            채택 이유                                                             |
|:----------------------------------:|:--------------------------:|:--------------------------------------------------------------------------------------------------------------------------------:|
|         Caffeine 로컬 캐시         |      Redis 분산 캐시       |                  단일 서버 환경에서 네트워크 홉 없이 ns 단위 응답. 분산 환경 전환 시 포트 어댑터만 교체하면 됨                   |
|      DB 기반 멱등성 (행 잠금)      |             —              |                   매 요청마다 DB 라운드트립 + 행 잠금 비용 발생. 캐시로 대부분 흡수하고 DB는 안전망으로만 활용                   |
| 원자적 단일 메서드(`getOrCreate`)  | 조회 / 저장 두 메서드 분리 |                 분리 시 TOCTOU 경쟁 조건이 호출자 책임으로 새어 나옴. 단일 메서드로 원자성을 포트 계약에서 강제                  |
| 후속 요청 블로킹 (block-and-share) |   Fail-fast (409) / Skip   | 사용자가 화면에서 보는 건 두 번째 응답 — 정상 결과를 돌려줘야 race가 보이지 않음. 락 대기는 수십 ms 수준이고 CPU도 점유하지 않음 |
| `IdempotencyResult` hit/miss 래핑  |        boolean 반환        |               캐시 히트 여부와 결과 값을 하나의 객체로 전달해, 호출자가 클라이언트에 중복 여부를 그대로 전파 가능                |
|        SHA-256 해시 키 생성        |    요청 필드 직접 연결     |                                키 길이 고정(64자), 상품 순서 무관 동일 키 보장, 개인정보 비식별화                                |
|  DB `orderId` 유니크 제약 안전망   |       캐시 단독 의존       |                              캐시 만료·서버 재시작 시 중복 방지 불가. DB 제약으로 최종 방어선 확보                               |

---

## 이 모델의 이후 변화

본문은 모놀리스 시점 Caffeine 로컬 캐시 기준으로, MSA 분리 이후 어댑터가 Redis 분산 store (`IdempotencyStoreRedisAdapter`)로 교체됐다.

- 단일 인스턴스 전제였던 로컬 캐시가 다중 인스턴스에서도 동일하게 멱등 보장을 하도록 확장
- `getOrCreate` 포트 계약과 원자성 원칙 (단일 원자 연산, TOCTOU 차단)은 그대로 유지

---

## 관련 위키

- [결제 상태 관리](state-management) — `PaymentEvent` 상태 머신과 복구 체계 (현재 EOS 컨슈머 모델 기준)
- [비동기 결제 처리](async-outbox) — Outbox 패턴과 비동기 승인 흐름 (모놀리스 시점 측정)
- [재시도/복구](retry-recovery) — 재시도 정책과 복구 사이클
- [보상 TX](compensation-tx) — 재고 복구 가드와 보상 처리 (Phase 5 모델 + 현재 모델 이후 변화 절)
- [트랜잭션 범위](tx-scope) — Checkout/Confirm 트랜잭션 경계

---

## 참고

- 블로그 포스트: [Checkout API 멱등성 보장 — Caffeine 캐시와 TOCTOU 경쟁 조건 해결](https://hyoguoo.github.io/blog/checkout-idempotency)

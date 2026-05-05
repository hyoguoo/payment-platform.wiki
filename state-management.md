# 결제 상태 관리 — 도메인 상태 머신과 장애 내성 복구 체계

> Phase 5 · 비동기 결제 아키텍처 전환

> ⚠️ **Phase 5 시점 — 이후 진화함**: RecoveryDecision + FCG (Final Confirmation Gate) + 격리 사이클은 유지된다. 단 PG 상태 조회 경계가 모놀리스 시점  
> in-process 호출 → MSA 분리 후 `pg-service` HTTP 호출로 이동했다 (Kafka 양방향 confirm 사이클 안). 토폴로지 / 호출  
> 경계는 [event-driven-choreography](event-driven-choreography) / [architecture](architecture) 참고.

---

## 배경

Phase 5에서 동기 결제 처리 구조를 비동기 Outbox 아키텍처로 전환하면서, 결제 상태 관리 체계도 함께 정교화가 필요했다.

### 기존 구현 문제

1. 재시도 중 상태를 구분할 수 없음: `UNKNOWN` 상태가 "알 수 없는 상태"와 "재시도 대기"를 모두 표현하며, 복구 대상이 `IN_PROGRESS`와 `UNKNOWN` 두 상태에 분산
2. 재시도 정책이 하드코딩: `RETRYABLE_LIMIT = 5`가 여러 곳에 분산, Backoff 간격 없이 고정 폴링 주기로만 재시도하여 장애 시 PG에 부하 집중
3. 실패 분류 기준이 예외 타입: 도메인 결과값(`PaymentConfirmResult`)이 있음에도 예외로 재변환하여 흐름 파악이 어려움
4. PG 상태를 조회하지 않는 복구 사이클: 무조건 승인 요청을 재발행하여 이전 호출이 성공했는지 알 수 없는 구조

이 작업에서 다음을 함께 해결했다.

- `UNKNOWN` → `RETRYING` 상태 변경 및 `QUARANTINED` 상태 추가
- `RetryPolicy` 도메인 객체 + `application.yml` 설정 주입 + FIXED/EXPONENTIAL 백오프
- `RecoveryDecision` 값 객체로 복구 결정 로직 집중
- `getStatusByOrderId` 선행 조회 패턴 도입
- 격리 전 최종 확인(한도 소진 직전 getStatus 1회 재호출)
- 재고 복구 가드(보상 TX 실행 전 결제 이벤트 종결 여부 검사)

---

## PaymentEvent 상태 머신

`PaymentEvent`는 결제 주문의 생명주기를 나타내는 핵심 애그리게이트다.

### 상태 정의

| 상태                 | 의미                                                     |
|--------------------|--------------------------------------------------------|
| `READY`            | Checkout 완료, 승인 요청 대기                                  |
| `IN_PROGRESS`      | PG 승인 진행 중 (paymentKey 기록 완료)                          |
| `RETRYING`         | 재시도 대기 중 — 백오프 대기 후 재시도 예정                             |
| `DONE`             | 승인 성공, 결제 완료                                           |
| `FAILED`           | 최종 실패 (재시도 한도 초과 또는 비재시도 오류)                           |
| `CANCELED`         | 전액 취소 — DONE 이후 환불 lifecycle                           |
| `PARTIAL_CANCELED` | 부분 취소 — 환불 금액 부분/전액 구분이 정산·회계에 직접 영향                   |
| `EXPIRED`          | checkout 후 30분 안에 confirm 미진입 시 만료 (스케줄러 처리)           |
| `QUARANTINED`      | 한도 소진 + 판단 불가 시 자동 복구 이탈 — FAILED 와 분리해 "운영자 개입 대기" 신호 |

9개 상태로 나눈 이유는 각 상태가 운영자·고객에게 다른 메시지를 의미하기 때문이다.
종결 상태(DONE/FAILED/EXPIRED/CANCELED/PARTIAL_CANCELED/QUARANTINED) 끼리도 후속 처리가 달라 enum 으로 분리해야 비즈니스 의미와 정합한다.

### 상태 전환 다이어그램

```mermaid
stateDiagram-v2
    classDef ready fill: #D6EAF8,color: #1B4F72,stroke: #2E86C1
    classDef inprogress fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef retrying fill: #FEF5E7,color: #7E5109,stroke: #F39C12
    classDef done fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef failed fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef quarantined fill: #F3E5F5,color: #4A148C,stroke: #7B1FA2
    [*] --> READY: checkout 완료
    READY --> IN_PROGRESS: PG 승인 요청 수신
    READY --> EXPIRED: 만료 (30분)
    READY --> RETRYING: 복구 사이클 재진입
    IN_PROGRESS --> DONE: PG 승인 성공
    IN_PROGRESS --> FAILED: non-retryable 오류
    IN_PROGRESS --> RETRYING: retryable 오류
    IN_PROGRESS --> QUARANTINED: 한도 소진 + 판단 불가
    RETRYING --> DONE: 재시도 성공
    RETRYING --> FAILED: non-retryable 또는 한도 소진 + 확정 실패
    RETRYING --> RETRYING: 한도 내 재시도
    RETRYING --> QUARANTINED: 한도 소진 + 판단 불가
    DONE --> CANCELED: 전액 취소
    DONE --> PARTIAL_CANCELED: 부분 취소
    DONE --> [*]
    FAILED --> [*]
    EXPIRED --> [*]
    CANCELED --> [*]
    PARTIAL_CANCELED --> [*]
    QUARANTINED --> [*]
    class READY ready
    class IN_PROGRESS inprogress
    class RETRYING retrying
    class DONE done
    class FAILED,EXPIRED,CANCELED,PARTIAL_CANCELED failed
    class QUARANTINED quarantined
```

### 상태 전환 가드

| 전환            | 허용 source 상태                 |
|---------------|------------------------------|
| → DONE        | IN_PROGRESS, RETRYING, DONE  |
| → FAILED      | READY, IN_PROGRESS, RETRYING |
| → RETRYING    | READY, IN_PROGRESS, RETRYING |
| → QUARANTINED | READY, IN_PROGRESS, RETRYING |

---

## PaymentOutbox 상태 머신

`PaymentOutbox`는 비동기 처리 단위로, `PaymentEvent`와 1:1로 대응하며, 중복 처리 방지(클레임)와 재시도 스케줄링을 담당한다.

### 상태 정의

| 상태          | 의미                                                     |
|-------------|--------------------------------------------------------|
| `PENDING`   | 처리 대기 중. 폴링 대상. `nextRetryAt`이 NULL이거나 현재 시각 이후인 것만 처리 |
| `IN_FLIGHT` | Worker가 처리 시작. 중복 처리 방지용 락 역할. `inFlightAt` 기록         |
| `DONE`      | PG 승인 성공                                               |
| `FAILED`    | 재시도 한도 초과 또는 비재시도 오류. 보상 TX 완료 상태                      |

PENDING / DONE / FAILED 3 상태로 끝낼 수도 있지만 IN_FLIGHT 를 추가해 4 상태로 둔 이유는,
claim 직후 PG 호출 중 Worker 가 사망하면 그 행이 PENDING 으로 보여 다른 Worker 가 즉시 재픽업할 위험이 생기므로,
타임아웃까지 머무는 IN_FLIGHT 가 안전 역할을 한다.

### 상태 전환 다이어그램

```mermaid
stateDiagram-v2
    classDef pending fill: #D6EAF8,color: #1B4F72,stroke: #2E86C1
    classDef inflight fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef done fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef failed fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    [*] --> PENDING: Outbox 레코드 생성 (승인 트랜잭션 내)
    PENDING --> IN_FLIGHT: claimToInFlight 원자적 선점
    IN_FLIGHT --> DONE: 성공 완료 처리
    IN_FLIGHT --> PENDING: 재시도 횟수 증가 및 대기 상태 복원
    IN_FLIGHT --> FAILED: 최종 실패 처리 또는 격리
    PENDING --> PENDING: 타임아웃된 작업 대기 상태로 복구 (5분 초과)
    class PENDING pending
    class IN_FLIGHT inflight
    class DONE done
    class FAILED failed
```

### 원자적 선점 — claimToInFlight

복구 사이클 진입 시 같은 건을 여러 Worker가 동시에 처리하는 것을 막기 위해, 단일 UPDATE 쿼리로 선점을 수행한다.

```sql
UPDATE payment_outbox
SET status       = 'IN_FLIGHT',
    in_flight_at = :now
WHERE order_id = :orderId
  AND status = 'PENDING'
  AND (next_retry_at IS NULL OR next_retry_at <= :now)
```

WHERE 절에 `status = 'PENDING'` 조건이 포함되어 있으므로, 두 Worker가 동시에 같은 건을 선점하려 해도 하나만 UPDATE에 성공한다.
실패한 Worker는 영향 행 수가 0이므로 즉시 포기한다.

---

## 두 상태의 연동

`PaymentEvent` 와 `PaymentOutbox` 는 1:1 로 대응되며, 항상 같은 `@Transactional` 경계(`PaymentTransactionCoordinator`) 내에서 함께 전환된다.

비즈니스 상태(`PaymentEvent`) 와 처리 상태(`PaymentOutbox`) 를 한 entity 에 합치지 않고 분리한 이유는 다음과 같다.

- claim 원자 선점(`PENDING → IN_FLIGHT`) 은 처리 메커니즘 전용이라 비즈니스 entity 에 두면 의미가 흐려짐
- `nextRetryAt` 같은 처리 정보는 비즈니스 entity 정보가 아님

|             시점              |         PaymentOutbox 전환          |    PaymentEvent 전환     |
|:---------------------------:|:---------------------------------:|:----------------------:|
|         결제 승인 단일 TX         |            PENDING 생성             |  READY → IN_PROGRESS   |
|        PG 상태 조회 → 성공        |         IN_FLIGHT → DONE          |         → DONE         |
|     PG 종결 실패 (취소/만료 등)      |        IN_FLIGHT → FAILED         | → FAILED (재고 복구 가드 적용) |
|      PG 미기록 → 승인 요청 성공      |         IN_FLIGHT → DONE          |         → DONE         |
| 재시도 가능 오류 또는 PG 진행 중 (한도 내) | IN_FLIGHT → PENDING + nextRetryAt |       → RETRYING       |
|        한도 소진 + 판단 불가        |        IN_FLIGHT → FAILED         |     → QUARANTINED      |
|  이미 로컬 종결 (REJECT_REENTRY)  |         IN_FLIGHT → DONE          |         변경 없음          |

---

## RecoveryDecision — 복구 결정 값 객체

PG 상태와 로컬 상태를 입력받아 6가지 결정 중 하나를 반환하는 순수 도메인 값 객체다. Spring 의존 없이 테스트 가능하며, 모든 복구 분기가 한 곳에 집중된다.

| Decision         | 의미                      | 후속 처리                     |
|------------------|-------------------------|---------------------------|
| COMPLETE_SUCCESS | PG DONE                 | 로컬 DONE 전이                |
| COMPLETE_FAILURE | PG 종결 실패 (취소/중단/만료 등)   | 보상 TX (재고 복구 + FAILED)    |
| ATTEMPT_CONFIRM  | PG에 기록 없음               | PG 승인 요청 후 결과 재평가         |
| RETRY_LATER      | PG 조회 오류 또는 진행 중 (한도 내) | RETRYING + nextRetryAt 설정 |
| QUARANTINE       | 한도 소진 + 판단 불가           | QUARANTINED (자동 복구 이탈)    |
| REJECT_REENTRY   | 로컬이 이미 종결 상태            | Outbox만 멱등 종결             |

### 정상 응답 경로 (from)

PG 상태 조회 결과를 기준으로 결정한다.

- PG DONE → COMPLETE_SUCCESS
- PG 종결 실패(CANCELED/ABORTED/EXPIRED/PARTIAL_CANCELED) → COMPLETE_FAILURE
- PG 진행 중(IN_PROGRESS/WAITING_FOR_DEPOSIT) → 한도 내 RETRY_LATER, 소진 시 QUARANTINE
- 로컬 이미 종결 → REJECT_REENTRY

### 예외 경로 (fromException)

PG 상태 조회 자체가 실패한 경우를 처리한다.

- `PaymentTossNonRetryableException` (PG에 기록 없음) → ATTEMPT_CONFIRM (승인 요청 시도)
- `PaymentTossRetryableException` (일시적 오류) → 한도 내 RETRY_LATER, 소진 시 QUARANTINE
- `PaymentGatewayStatusUnmappedException` (매핑 불가) → 한도 내 RETRY_LATER, 소진 시 QUARANTINE

---

## 재고 복구 가드

보상 TX는 재고를 복구하는 되돌릴 수 없는 작업이므로, 실행 전에 결제 이벤트가 비종결인지 한 번 더 확인한다.
**재고 복구 트리거는 결제 이벤트 상태 하나뿐이다** — Outbox 상태는 Worker 선점·재시도 스케줄링용 운영 장치이며 재고 복구 판정에는 쓰지 않는다.

비정상 데이터(타임아웃 복구 후 상태 불일치, 서버 크래시 후 재진입 등)가 보상 TX까지 도달했을 때 재고를 함부로 건드리지 않기 위한 안전망이다.

```mermaid
flowchart TD
    classDef check fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef skip fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    classDef exec fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    A["보상 TX 진입"] --> C{"PaymentEvent가 비종결인가?"}:::check
    C -- " NO " --> D["재고 복구 건너뜀"]:::skip
    C -- " YES " --> F["재고 복구 수행\n+ Outbox → FAILED\n+ PaymentEvent → FAILED"]:::exec
```

TX 시작 시점에 PaymentEvent를 DB에서 다시 조회하여, 비종결일 때만 재고를 복구한다.

---

## 격리 전 최종 확인

재시도 중 마지막 요청이 성공했을 수도 있으므로, 격리 직전에 `getStatusByOrderId`를 한 번 더 호출하여 PG 상태를 최종 확인한다.

```mermaid
flowchart TD
    classDef success fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef failure fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef quarantine fill: #F3E5F5,color: #4A148C,stroke: #7B1FA2
    classDef action fill: #EBF5FB,color: #21618C,stroke: #3498DB
    A["한도 소진 시점"] --> B["getStatus 1회 최종 재확인"]:::action
    B -->|" DONE "| C["COMPLETE_SUCCESS(성공 승격)"]:::success
    B -->|" PG 종결 실패 "| D["COMPLETE_FAILURE(재고 복구 + FAILED)"]:::failure
    B -->|" 판단 불가 "| F["QUARANTINE(격리, 재고 복구 금지)"]:::quarantine
```

---

## 복구 스케줄러 구성

복구 처리를 담당하는 세 스케줄러의 역할은 다음과 같다.

| 스케줄러                  | 트리거      | 역할                                              |
|-----------------------|----------|-------------------------------------------------|
| OutboxImmediateWorker | 채널 수신 즉시 | PG 승인 요청 직후 Outbox에 발행된 건을 즉시 처리                |
| OutboxWorker          | 5초 주기 폴링 | IN_FLIGHT 타임아웃 복구 / PENDING 건 배치 조회 후 복구 사이클 위임 |
| PaymentScheduler      | 5분 주기    | 30분 이상 READY 상태인 만료 건을 EXPIRED로 전이              |

OutboxWorker는 매 틱마다 두 단계를 순서대로 수행한다.

1. IN_FLIGHT 상태가 일정 시간(기본 5분) 이상 지속된 건을 PENDING으로 복구
2. PENDING 건을 배치 조회하고, 각 건에 대해 `claimToInFlight`로 PENDING → IN_FLIGHT 원자적 선점 후 복구 처리 시작

PaymentScheduler 의 5분 주기는 **EXPIRED 만료 한도(30분)의 1/6**으로 하여 만료 직후 늦어도 5분 안에 EXPIRED 전이를 보장하면서,
더 짧으면 부하만 늘고 더 길면 만료 후 한참 READY 상태가 잔류한다.
EXPIRED 만료 한도(30분) 자체는 PG 결제 세션 일반 관례를 따른다.

---

## 복구 사이클 전체 플로우

복구 사이클(`OutboxProcessingService`)의 구조를 플로우차트로 정리하면 다음과 같다.

```mermaid
flowchart TD
    classDef success fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef retryable fill: #FEF5E7,color: #7E5109,stroke: #F39C12
    classDef failure fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef quarantine fill: #F3E5F5,color: #4A148C,stroke: #7B1FA2
    classDef action fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef check fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef skip fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    A["복구 틱"] --> CL["claimToInFlight\n원자 선점"]:::action
    CL -->|" 선점 실패 "| SKIP["다른 Worker 처리 중 → 포기"]:::skip
    CL -->|" 선점 성공 "| LC{"로컬 종결 검사"}:::check
    LC -->|" 이미 종결 "| REENTRY["REJECT_REENTRY\nOutbox만 멱등 종결"]:::skip
    LC -->|" 비종결 "| GS["PG 상태 선행 조회"]:::action
    GS -->|" DONE "| SUCCESS["COMPLETE_SUCCESS"]:::success
    GS -->|" PG 종결 실패 "| FAILURE["COMPLETE_FAILURE"]:::failure
    GS -->|" PG 기록 없음 "| CONFIRM["ATTEMPT_CONFIRM"]:::action
    GS -->|" 일시 오류 + 한도 미소진 "| RETRY["RETRY_LATER"]:::retryable
    SUCCESS --> TX_DONE["PaymentEvent → DONE\nOutbox → DONE"]:::success
    FAILURE --> GUARD{"재고 복구 가드"}:::check
    CONFIRM --> CF["PG 승인 요청"]:::action
    RETRY --> TX_RETRY["PaymentEvent → RETRYING\nnextRetryAt 설정\nOutbox → PENDING"]:::retryable
    CF -->|" 승인 성공 "| TX_DONE
    CF -->|" retryable + 한도 미소진 "| TX_RETRY
    CF -->|" non-retryable "| GUARD
    CF -->|" retryable + 한도 소진 "| FINAL
    TX_RETRY -->|" 한도 소진 "| FINAL
    FINAL["격리 전 최종 확인\ngetStatus 1회 재호출"]:::action
    FINAL -->|" DONE "| TX_DONE
    FINAL -->|" PG 종결 실패 "| GUARD
    FINAL -->|" 판단 불가 "| QU["QUARANTINE"]:::quarantine
    GUARD -->|" 조건 충족 "| TX_COMP["재고 복구 + FAILED"]:::failure
    GUARD -->|" 조건 미충족 "| TX_SKIP["재고 복구 건너뜀"]:::skip
```

---

## RetryPolicy — 백오프 전략

재시도 정책은 `RetryPolicy` 도메인 레코드로 표현되며, `RetryPolicyProperties`(`application.yml`)를 통해 외부에서 주입된다.

### 설정 항목

```yaml
payment:
  retry:
    max-attempts: 5          # 최대 재시도 횟수 (기본 5)
    backoff-type: FIXED      # FIXED 또는 EXPONENTIAL
    base-delay-ms: 5000      # 기본 대기 시간 (ms)
    max-delay-ms: 60000      # EXPONENTIAL 상한 — 5s × 2^N 이 N=4 (80s) -> 60초로 한도 설정
```

### BackoffType

| 전략            | 공식                                            | 예시 (baseDelay=5s)                          |
|---------------|-----------------------------------------------|--------------------------------------------|
| `FIXED`       | `baseDelayMs` 고정                              | 1회차: 5s, 2회차: 5s, 3회차: 5s …                |
| `EXPONENTIAL` | `min(baseDelayMs × 2^retryCount, maxDelayMs)` | 1회차: 10s, 2회차: 20s, 3회차: 40s, 4회차: 60s(상한) |

### nextRetryAt 스케줄링

재시도 결정 시 `PaymentOutbox.nextRetryAt`에 다음 처리 시각이 기록된다.

```sql
-- findPendingBatch 폴링 쿼리
WHERE status = 'PENDING'
  AND (next_retry_at IS NULL OR next_retry_at <= NOW())
ORDER BY created_at
LIMIT :batchSize

-- claimToInFlight 쿼리 (이중 방어)
UPDATE payment_outbox
SET status       = 'IN_FLIGHT',
    in_flight_at = NOW()
WHERE order_id = :orderId
  AND status = 'PENDING'
  AND (next_retry_at IS NULL OR next_retry_at <= NOW())
```

`findPendingBatch`에서 필터링하더라도 race condition으로 조기 클레임이 가능하기 때문에 `claimToInFlight` 쿼리에도 동일한 조건을 추가하여 이중으로 방어한다.

---

## 설계 결정 요약

| 결정                                    | 이유                                                           |
|---------------------------------------|--------------------------------------------------------------|
| `UNKNOWN` → `RETRYING` 상태 변경          | "알 수 없는 상태"가 아닌 "재시도 대기 중"이라는 의미를 명확히 부여                     |
| `QUARANTINED` 상태 추가                   | 한도 소진 후 판단 불가 시 자동 복구에서 영구 이탈, 관리자 개입 유도                     |
| `RecoveryDecision` 값 객체               | 모든 복구 분기를 한 곳에 집중, Spring 의존 없이 순수 테스트 가능                    |
| `getStatusByOrderId` 선행 조회            | 무조건 승인 재요청 대신 PG 상태를 먼저 확인하여 불필요한 중복 요청 제거                   |
| 격리 전 최종 확인                            | 한도 소진 직전 성공 가능성을 마지막으로 확인, 성공 건의 오격리 방지                      |
| 재고 복구 가드 (결제 이벤트 종결 검사)               | 결제 이벤트 비종결일 때만 재고를 복구하여, 동시성 경합·타임아웃 복구 후 상태 불일치에서도 이중 복구 차단 |
| `RetryPolicy` 도메인 레코드 분리              | 정책 변경 시 코드 수정 없이 설정으로 제어; 테스트에서 정책 교체 용이                     |
| `nextRetryAt` DB 기록                   | 서버 재시작 후에도 백오프 간격 유지; 폴링 쿼리로 조기 처리 방지                        |
| 재시도는 OutboxWorker 전용                  | ImmediateWorker 채널에 재push하면 `nextRetryAt` 우회 위험              |
| claimToInFlight에도 `nextRetryAt` 조건 추가 | race condition에서 findPendingBatch 필터만으로는 불완전, 이중 방어          |

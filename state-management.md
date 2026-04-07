# 결제 상태 관리 — 도메인 상태 머신과 백오프 기반 재시도

> Phase 5 · 비동기 결제 아키텍처 전환

---

## 배경

Phase 5에서 동기 결제 처리 구조를 비동기 Outbox 아키텍처로 전환하면서, 결제 상태 관리 체계도 함께 정교화가 필요했다.

### 기존 구현 문제

1. 재시도 중 상태를 구분할 수 없음: `RETRYING` 상태 부재로 "첫 시도 대기"와 "재시도 대기"가 모두 `IN_PROGRESS`로 표현되어 운영 중 재시도 현황 파악 불가
2. 재시도 정책이 하드코딩: `RETRYABLE_LIMIT = 5`가 여러 곳에 분산, Backoff 간격 없이 고정 폴링 주기로만 재시도하여 장애 시 PG에 부하 집중
3. 실패 분류 기준이 예외 타입: 도메인 결과값(`PaymentConfirmResult`)이 있음에도 `PaymentToss*RetryableException` 재변환하여 흐름 파악이 어려움

이 작업에서 세 가지를 동시에 해결했다.

- `RETRYING` 상태 추가 및 `retryCount` 활용
- `RetryPolicy` 도메인 객체 + `application.yml` 설정 주입 + FIXED/EXPONENTIAL 백오프
- 예외 변환 제거, `PaymentConfirmResultStatus` enum 반환값으로 분기

---

## PaymentEvent 상태 머신

`PaymentEvent`는 결제 주문의 생명주기를 나타내는 핵심 애그리게이트다.

### 상태 정의

| 상태                 | 의미                                  |
|--------------------|-------------------------------------|
| `READY`            | Checkout 완료, 승인 요청 대기               |
| `IN_PROGRESS`      | Toss API 승인 진행 중 (paymentKey 기록 완료) |
| `RETRYING`         | Toss API 일시 오류 — 백오프 대기 후 재시도 예정    |
| `DONE`             | 승인 성공, 결제 완료                        |
| `FAILED`           | 최종 실패 (재시도 한도 초과 또는 비재시도 오류)        |
| `CANCELED`         | 전액 취소                               |
| `PARTIAL_CANCELED` | 부분 취소                               |
| `EXPIRED`          | 승인 기간 만료 (스케줄러 처리)                  |

### 상태 전환 다이어그램

```mermaid
stateDiagram-v2
    classDef ready fill: #D6EAF8, color: #1B4F72, stroke: #2E86C1
    classDef inprogress fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef retrying fill: #FEF5E7, color: #7E5109, stroke: #F39C12
    classDef done fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef failed fill: #FADBD8, color: #7B241C, stroke: #E74C3C
    [*] --> READY: checkout 완료
    READY --> IN_PROGRESS: executePayment()\npaymentKey 기록
    READY --> FAILED: 재고 부족\n(handleStockFailure)
    READY --> EXPIRED: expire()\n만료 스케줄러
    IN_PROGRESS --> DONE: markPaymentAsDone()
    IN_PROGRESS --> RETRYING: markPaymentAsRetrying()\n(Retryable 오류)
    IN_PROGRESS --> FAILED: markPaymentAsFail()\n(Non-Retryable 오류 또는 재고 부족)
    RETRYING --> DONE: markPaymentAsDone()\n(재시도 성공)
    RETRYING --> RETRYING: markPaymentAsRetrying()\n(재시도 또 실패)
    RETRYING --> FAILED: markPaymentAsFail()\n(재시도 한도 초과)
    DONE --> CANCELED: cancel()
    DONE --> PARTIAL_CANCELED: partialCancel()
    class READY ready
    class IN_PROGRESS inprogress
    class RETRYING retrying
    class DONE done
    class FAILED,EXPIRED,CANCELED,PARTIAL_CANCELED failed
```

---

## PaymentOutbox 상태 머신

`PaymentOutbox`는 비동기 처리 단위로, `PaymentEvent`와 1:1로 대응하며, 중복 처리 방지(클레임)와 재시도 스케줄링을 담당한다.

### 상태 정의

| 상태          | 의미                                                     |
|-------------|--------------------------------------------------------|
| `PENDING`   | 처리 대기 중. 폴링 대상. `nextRetryAt`이 NULL이거나 현재 시각 이후인 것만 처리 |
| `IN_FLIGHT` | 워커가 처리 시작. 중복 처리 방지용 락 역할. `inFlightAt` 기록             |
| `DONE`      | Toss confirm 성공                                        |
| `FAILED`    | 재시도 한도 초과 또는 비재시도 오류. 보상 트랜잭션 완료 상태                    |

### 상태 전환 다이어그램

```mermaid
stateDiagram-v2
    classDef pending fill: #D6EAF8, color: #1B4F72, stroke: #2E86C1
    classDef inflight fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef done fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef failed fill: #FADBD8, color: #7B241C, stroke: #E74C3C
    [*] --> PENDING: createPendingRecord()\n(confirm() TX 내)
    PENDING --> IN_FLIGHT: claimToInFlight()\nWHERE nextRetryAt IS NULL OR ≤ NOW()\nREQUIRES_NEW TX (즉시 커밋)
    IN_FLIGHT --> DONE: toDone()
    IN_FLIGHT --> PENDING: incrementRetryCount(policy, now)\nnextRetryAt 설정 후 PENDING 복원
    IN_FLIGHT --> FAILED: toFailed()
    PENDING --> PENDING: IN_FLIGHT 타임아웃 복구\nrecoverTimedOutInFlightRecords()\n5분 초과 시 PENDING 복원
    class PENDING pending
    class IN_FLIGHT inflight
    class DONE done
    class FAILED failed
```

- IN_FLIGHT 타임아웃: `inFlightAt` 기준 N분(기본 5분) 초과 시 `PENDING`으로 복귀
- 워커 비정상 종료 시 해당 레코드가 IN_FLIGHT에 영구 고착되는 것을 방지

---

## 두 상태의 연동

`PaymentEvent`와 `PaymentOutbox`는 항상 같은 `@Transactional` 경계(`PaymentTransactionCoordinator`) 내에서 함께 전환된다.

|            시점             |         PaymentOutbox 전환          |   PaymentEvent 전환   |
|:-------------------------:|:---------------------------------:|:-------------------:|
|      confirm() 단일 TX      |            PENDING 생성             | READY → IN_PROGRESS |
|          Toss 성공          |         IN_FLIGHT → DONE          |       → DONE        |
|   Retryable 오류 (한도 미초과)   | IN_FLIGHT → PENDING + nextRetryAt |     → RETRYING      |
| Non-Retryable 오류 또는 한도 초과 |        IN_FLIGHT → FAILED         |  → FAILED (재고 복원)   |

---

## 예외 상태 처리 전체 분류

### Toss API 오류 분류 기준

`TossPaymentGatewayStrategy.isRetryable(errorCode)`가 오류 코드를 검사하여 `PaymentConfirmResultStatus`를 결정한다.

#### 재시도 가능(Retryable) 오류 코드

|                     코드                      |      의미       |
|:-------------------------------------------:|:-------------:|
|              `PROVIDER_ERROR`               |   PG사 내부 오류   |
| `FAILED_PAYMENT_INTERNAL_SYSTEM_PROCESSING` | Toss 내부 처리 실패 |
|     `FAILED_INTERNAL_SYSTEM_PROCESSING`     | 내부 시스템 처리 실패  |
|           `UNKNOWN_PAYMENT_ERROR`           | 알 수 없는 결제 오류  |
|               `NETWORK_ERROR`               |    네트워크 오류    |
|             `TIMEOUT*` (prefix)             |  각종 타임아웃 오류   |
|            `PAY_PROCESS_ABORTED`            |  결제 프로세스 중단   |

위 코드를 제외한 모든 오류는 Non-Retryable 로 취급하여, 즉시 보상 트랜잭션 실행한다.

### 전체 예외 처리 흐름

```mermaid
flowchart TD
    classDef success fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef retryable fill: #FEF5E7, color: #7E5109, stroke: #F39C12
    classDef nonretryable fill: #FADBD8, color: #7B241C, stroke: #E74C3C
    classDef action fill: #EBF5FB, color: #21618C, stroke: #3498DB
    CONFIRM["Toss API POST /confirm"]
    CONFIRM -->|" HTTP 200\nstatus=DONE "| SUCCESS["PaymentConfirmResultStatus.SUCCESS"]
    CONFIRM -->|" HTTP 4xx/5xx\n오류 코드 수신 "| CLASSIFY{"isRetryable(errorCode)?"}
    CONFIRM -->|" 네트워크 타임아웃\n연결 실패 "| RETRYABLE["PaymentConfirmResultStatus.RETRYABLE_FAILURE"]
    CLASSIFY -->|" Yes (일시 장애) "| RETRYABLE
    CLASSIFY -->|" No (영구 실패) "| NON_RETRYABLE["PaymentConfirmResultStatus.NON_RETRYABLE_FAILURE"]
    SUCCESS --> S1["executePaymentSuccessCompletionWithOutbox()\n⎿ Outbox: IN_FLIGHT → DONE\n⎿ PaymentEvent: → DONE"]
    NON_RETRYABLE --> NR1["executePaymentFailureCompensationWithOutbox()\n⎿ Outbox: IN_FLIGHT → FAILED\n⎿ increaseStockForOrders() — 재고 복원\n⎿ PaymentEvent: → FAILED"]
    RETRYABLE --> RETRY_CHECK{"policy.isExhausted(retryCount)?"}
    RETRY_CHECK -->|" No (retryCount < maxAttempts) "| RETRY["executePaymentRetryWithOutbox()\n⎿ Outbox: IN_FLIGHT → PENDING\n nextRetryAt = now + backoff\n⎿ PaymentEvent: → RETRYING"]
    RETRY_CHECK -->|" Yes (한도 초과) "| NR1
    RETRY -->|" nextRetryAt 도달 후 재처리 "| CONFIRM
    class SUCCESS success
    class RETRYABLE retryable
    class NON_RETRYABLE nonretryable
class S1,NR1,RETRY action
```

### 상태별 전체 예외 시나리오

| 발생 위치              | 원인                            | PaymentEvent 전환 | PaymentOutbox 전환    | 재고 현황     | 복구 및 정합성 보장                      |
|:-------------------|:------------------------------|:----------------|:--------------------|:----------|:---------------------------------|
| **Toss API 호출**    | Non-Retryable 오류              | → FAILED        | IN_FLIGHT → FAILED  | 점유(차감) 상태 | 보상 TX 즉시 실행하여 재고 복원              |
| **Toss API 호출**    | Retryable 오류 (한도 미초과)         | → RETRYING      | IN_FLIGHT → PENDING | 점유(차감) 유지 | 백오프 대기 후 재시도 루프 진입               |
| **Toss API 호출**    | Retryable 오류 (한도 초과)          | → FAILED        | IN_FLIGHT → FAILED  | 점유(차감) 상태 | 보상 TX 즉시 실행하여 재고 복원              |
| **IN_FLIGHT 타임아웃** | **서버 비정상 종료**<br>(성공/보상 처리 중) | 변경 없음           | IN_FLIGHT → PENDING | 점유(차감) 유지 | 타임아웃 복구 후 **재처리 루프에서 보상 TX 재시행** |
| **만료 스케줄러**        | READY 상태 30분 초과               | READY → EXPIRED | (없음)                | 점유 전 상태   | 상태만 EXPIRED로 전환                  |

---

## 비정상 종료 시 복구 메커니즘 (결과적 정합성)

Toss API(PG) 호출 직후 혹은 성공/실패 처리 도중 서버 장애가 발생하여 트랜잭션이 커밋되지 않은 경우, 시스템은 **PG의 실제 상태를 우리 DB에 강제로 동기화**하여 최종 정합성을 보장한다.

### 1. 복구 메커니즘 개요 (통합 루프)

서버가 비정상 종료되면 우리 DB에는 PG 응답 결과가 기록되지 않고, Outbox 레코드는 `IN_FLIGHT` 상태로 고착된다.

1. **상태 고착**: DB 상에서 Outbox는 여전히 `IN_FLIGHT` 상태이며, 처리 결과(성공/실패)는 유실
2. **타임아웃 감지**: 서버 재기동 후 `OutboxWorker`가 5분이 경과한 `IN_FLIGHT` 레코드를 찾아 `PENDING`으로 강제 복원
3. **PG 재호출**: 워커는 이 레코드를 처음부터 다시 처리하며 Toss API(`confirm`) 호출
4. **상태 동기화**: Toss는 이미 해당 주문을 처리(성공 혹은 실패)한 상태이므로, 재호출 결과에 따라 우리 DB의 상태 PG와 일치

### 2. 시나리오별 결과적 정합성 경로

| 시나리오              | PG(Toss) 상태     | 우리 DB 상태 (장애 직후)    | 복구 루프의 동작                                | 최종 결과                     |
|:------------------|:----------------|:--------------------|:-----------------------------------------|:--------------------------|
| **결제 완료 처리 중 장애** | **DONE** (성공)   | `IN_PROGRESS` (미완료) | Toss 재호출 → "이미 성공" 응답 수신 → 성공 처리 재실행     | **DONE** 완료               |
| **재고 복구 처리 중 장애** | **FAILED** (실패) | `IN_PROGRESS` (미완료) | Toss 재호출 → "실패" 응답 수신 → 보상 TX(재고 복구) 재실행 | **FAILED** 및 **재고 복구 완료** |

#### 경로 A: 결제 성공 루트 (Eventual Success)

- **현상**: PG 결제는 이미 승인되었으나, 우리 DB만 결제 완료(`DONE`) 처리가 안 된 상태
- **복구**: 다시 물어보면 PG가 "성공했다"고 알려주므로, 우리 서버도 다시 성공 처리 로직을 타서 결제 완료 상태로 이동

#### 경로 B: 결제 실패 루트 (Eventual Compensation)

- **현상**: PG 결제는 이미 거절되었으나, 우리 DB가 재고 복구 및 실패(`FAILED`) 처리를 하던 중 멈춘 상태
- **복구**: 다시 물어보면 PG가 "실패했다"고 알려주므로, 우리 서버도 다시 보상 트랜잭션 로직을 타서 **누락되었던 재고 복구**를 수행 후 최종 실패 처리

### 3. 결과적 정합성 복구 흐름도

```mermaid
sequenceDiagram
    autonumber
    participant PG as Toss Payments
    participant DB as Our Database
    participant W as OutboxWorker
    Note over PG, DB: [장애 발생 시나리오]
    W ->> PG: confirm() 호출 (성공 혹은 실패 응답 수신)
    W ->> DB: 로직 처리 중 서버 장애 (TX 롤백)
    Note right of DB: Outbox: IN_FLIGHT 고착<br/>결과 기록 유실
    Note over PG, DB: [복구 메커니즘 가동]
    W ->> DB: recoverTimedOutInFlightRecords()<br/>(5분 경과 레코드 감지)
    DB -->> W: IN_FLIGHT → PENDING 복구
    Note over PG, DB: [재처리 및 상태 동기화]
    W ->> PG: confirm() 재호출 (동일 주문)
    PG -->> W: 기존 처리 결과 반환 (DONE or FAILED)
    W ->> DB: PG 결과에 따른 최종 처리 커밋
    Note right of DB: Payment & Outbox 상태 일치 완료
```

처리 도중 어느 시점에 서버가 다운되더라도, `IN_FLIGHT` 타임아웃 → `PENDING` 복구 → 재처리 루프가 **PG 상태를 우리 DB에 강제로 투영**하여 정합성을 완성한다.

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
    max-delay-ms: 60000      # 최대 대기 시간 상한 (EXPONENTIAL에서만 적용)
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

| 결정                                            | 이유                                                  |
|-----------------------------------------------|-----------------------------------------------------|
| `RETRYING` 상태 추가                              | 비동기 구조에서 재시도 대기 중 상태를 운영 모니터링에서 구분 필요               |
| `RetryPolicy` 도메인 레코드 분리                      | 정책 변경 시 코드 수정 없이 설정으로 제어; 테스트에서 정책 교체 용이            |
| 예외 변환 제거 (`PaymentConfirmResultStatus` 직접 반환) | 도메인 결과값이 분류 기준 — 예외로 우회하면 흐름 불명확, 테스트 시 모킹 복잡       |
| `nextRetryAt` DB 기록                           | 서버 재시작 후에도 백오프 간격 유지; 폴링 쿼리로 조기 처리 방지               |
| 재시도는 OutboxWorker 전용                          | ImmediateWorker 채널에 재push하면 `nextRetryAt` 우회 위험     |
| claimToInFlight에도 `nextRetryAt` 조건 추가         | race condition에서 findPendingBatch 필터만으로는 불완전, 이중 방어 |

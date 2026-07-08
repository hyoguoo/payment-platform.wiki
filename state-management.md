# 결제 상태 관리 — 도메인 상태 머신과 장애 내성 복구 체계

> Phase 5 · 비동기 결제 아키텍처 전환

> ⚠️ Phase 5 시점 — 이후 EOS (Exactly-Once-Semantics) 컨슈머 모델로 전면 대체

---

## 배경

Phase 5에서 비동기 Outbox 아키텍처로 전환하면서, 결제 상태 관리 체계도 다시 다듬었다.

### 기존 구현 문제

1. 재시도 중 상태를 구분할 수 없음: `UNKNOWN` 상태가 "알 수 없는 상태"와 "재시도 대기"를 모두 표현하며, 복구 대상이 `IN_PROGRESS`와 `UNKNOWN` 두 상태에 분산
2. 재시도 정책이 하드코딩: `RETRYABLE_LIMIT = 5`가 여러 곳에 분산, Backoff 간격 없이 고정 폴링 주기로만 재시도하여 장애 시 PG에 부하 집중
3. 실패 분류 기준이 예외 타입: 도메인 결과값 (`PaymentConfirmResult`)이 있음에도 예외로 재변환하여 흐름 파악이 어려움
4. PG 상태를 조회하지 않는 복구 사이클: 무조건 승인 요청을 재발행하여 이전 호출이 성공했는지 알 수 없는 구조

이 작업에서 다음의 작업을 진행했다.

- `UNKNOWN` → `RETRYING` 상태 변경 및 `QUARANTINED` 상태 추가
- `RetryPolicy` 도메인 객체 + `application.yml` 설정 주입 + FIXED/EXPONENTIAL 백오프
- `RecoveryDecision` 값 객체로 복구 결정 로직 집중
- `getStatusByOrderId` 선행 조회 패턴 도입
- 격리 전 최종 확인 (한도 소진 직전 getStatus 1회 재호출)
- 재고 복구 가드 (보상 TX 실행 전 결제 이벤트 종결 여부 검사)

---

## PaymentEvent 상태 머신

`PaymentEvent`는 결제 주문의 생명주기를 나타내는 핵심 애그리게이트다.

### 상태 정의

|        상태        |                                        의미                                        |
|:------------------:|:----------------------------------------------------------------------------------:|
|      `READY`       |                           Checkout 완료, 승인 요청 대기                            |
|   `IN_PROGRESS`    |                       PG 승인 진행 중 (paymentKey 기록 완료)                       |
|     `RETRYING`     |                    재시도 대기 중 — 백오프 대기 후 재시도 예정                     |
|       `DONE`       |                                승인 성공, 결제 완료                                |
|      `FAILED`      |                  최종 실패 (재시도 한도 초과 또는 비재시도 오류)                   |
|     `CANCELED`     |                        전액 취소 — DONE 이후 환불 lifecycle                        |
| `PARTIAL_CANCELED` |            부분 취소 — 환불 금액 부분/전액 구분이 정산·회계에 직접 영향            |
|     `EXPIRED`      |            checkout 후 30분 안에 confirm 미진입 시 만료 (스케줄러 처리)            |
|   `QUARANTINED`    | 한도 소진 + 판단 불가 시 자동 복구 이탈 — FAILED 와 분리해 "운영자 개입 대기" 신호 |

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

---

## PaymentOutbox 상태 머신

`PaymentOutbox`는 비동기 처리 단위로, `PaymentEvent`와 1:1로 대응하며, 중복 처리 방지 (클레임)와 재시도 스케줄링을 담당한다.

### 상태 정의

|    상태     |                                           의미                                           |
|:-----------:|:----------------------------------------------------------------------------------------:|
|  `PENDING`  |      처리 대기 중. 폴링 대상. `nextRetryAt`이 NULL이거나 현재 시각 이후인 것만 처리      |
| `IN_FLIGHT` |             Worker가 처리 시작. 중복 처리 방지용 락 역할. `inFlightAt` 기록              |
|   `DONE`    |                                     Kafka 발행 성공                                      |
|  `FAILED`   | 정의된 종결 상태이나 현재 도달하는 코드 경로 0건 — 전이 메서드 자체가 없는 dead terminal |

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

같은 건을 여러 Worker가 동시에 처리하는 것을 막기 위해, 단일 UPDATE 쿼리로 선점한다.

```sql
UPDATE payment_outbox
SET status       = 'IN_FLIGHT',
    in_flight_at = :now
WHERE order_id = :orderId
  AND status = 'PENDING'
  AND (next_retry_at IS NULL OR next_retry_at <= :now)
```

WHERE 절에 `status = 'PENDING'` 조건을 포함해, 두 Worker가 동시에 같은 건을 선점하려 해도 하나만 UPDATE에 성공한다.

---

## 두 상태의 연동

`PaymentEvent` 와 `PaymentOutbox` 는 1:1 로 대응되며, 항상 같은 `@Transactional` 경계 (`PaymentTransactionCoordinator`) 내에서 함께 전환된다.

|                    시점                    |        PaymentOutbox 전환         |       PaymentEvent 전환        |
|:------------------------------------------:|:---------------------------------:|:------------------------------:|
|             결제 승인 단일 TX              |           PENDING 생성            |      READY → IN_PROGRESS       |
|            PG 상태 조회 → 성공             |         IN_FLIGHT → DONE          |             → DONE             |
|        PG 종결 실패 (취소/만료 등)         |        IN_FLIGHT → FAILED         | → FAILED (재고 복구 가드 적용) |
|         PG 미기록 → 승인 요청 성공         |         IN_FLIGHT → DONE          |             → DONE             |
| 재시도 가능 오류 또는 PG 진행 중 (한도 내) | IN_FLIGHT → PENDING + nextRetryAt |           → RETRYING           |
|           한도 소진 + 판단 불가            |        IN_FLIGHT → FAILED         |         → QUARANTINED          |
|      이미 로컬 종결 (REJECT_REENTRY)       |         IN_FLIGHT → DONE          |           변경 없음            |

비즈니스 상태 (`PaymentEvent`) 와 처리 상태 (`PaymentOutbox`) 를 한 entity 에 합치지 않고 분리한 이유는 다음과 같다.

- claim 원자 선점 (`PENDING → IN_FLIGHT`) 은 처리 메커니즘 전용이라 비즈니스 entity 에 두면 의미가 흐려짐
- `nextRetryAt` 같은 처리 정보는 비즈니스 entity 정보가 아님

---

## RecoveryDecision 기반 복구 사이클

`RecoveryDecision`은 PG 상태와 로컬 상태를 입력받아 6가지 결정 중 하나를 반환하는 순수 도메인 값 객체였다.

|     Decision     |                의미                 |          후속 처리           |
|:----------------:|:-----------------------------------:|:----------------------------:|
| COMPLETE_SUCCESS |               PG DONE               |        로컬 DONE 전이        |
| COMPLETE_FAILURE |  PG 종결 실패 (취소/중단/만료 등)   | 보상 TX (재고 복구 + FAILED) |
| ATTEMPT_CONFIRM  |           PG에 기록 없음            | PG 승인 요청 후 결과 재평가  |
|   RETRY_LATER    | PG 조회 오류 또는 진행 중 (한도 내) | RETRYING + nextRetryAt 설정  |
|    QUARANTINE    |        한도 소진 + 판단 불가        | QUARANTINED (자동 복구 이탈) |
|  REJECT_REENTRY  |        로컬이 이미 종결 상태        |      Outbox만 멱등 종결      |

복구 사이클 (`OutboxProcessingService`)은 매 틱마다 IN_FLIGHT 원자 선점 → 로컬 종결 검사 → PG 상태 선행 조회 → 위 6분기 판정 → 격리 전 최종 확인 순으로 동작했다.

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
    CL -->|" 선점 실패 "| SKIP["다른 Worker 처리 중 -> 포기"]:::skip
    CL -->|" 선점 성공 "| LC{"로컬 종결 검사"}:::check
    LC -->|" 이미 종결 "| REENTRY["REJECT_REENTRY\nOutbox만 멱등 종결"]:::skip
    LC -->|" 비종결 "| GS["PG 상태 선행 조회"]:::action
    GS -->|" DONE "| SUCCESS["COMPLETE_SUCCESS"]:::success
    GS -->|" PG 종결 실패 "| FAILURE["COMPLETE_FAILURE"]:::failure
    GS -->|" PG 기록 없음 "| CONFIRM["ATTEMPT_CONFIRM"]:::action
    GS -->|" 일시 오류 + 한도 미소진 "| RETRY["RETRY_LATER"]:::retryable
    SUCCESS --> TX_DONE["PaymentEvent -> DONE\nOutbox -> DONE"]:::success
    FAILURE --> GUARD{"재고 복구 가드"}:::check
    CONFIRM --> CF["PG 승인 요청"]:::action
    RETRY --> TX_RETRY["PaymentEvent -> RETRYING\nnextRetryAt 설정\nOutbox -> PENDING"]:::retryable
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

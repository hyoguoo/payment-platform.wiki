# 보상 TX 실패 대응 — 이중 장애 상황의 최종 일관성 확보

> Phase 4 · 데이터 정합성 심화 및 중복 제어

> ⚠️ **Phase 4 시점 — 이후 진화함**: D12 가드 로직 자체는 유지되며, MSA 분리 후 재고 복구는 product-service 호출 (cross-service Kafka 이벤트) 로 진화했다. 단일 모듈 내 보상에서 분산 보상 흐름으로. 현재 시스템은 [event-driven-choreography](event-driven-choreography) / [message-delivery-and-dedupe](message-delivery-and-dedupe) 참고.

---

## 문제 배경

트랜잭션 범위 최소화([tx-scope](tx-scope) 참고)로 외부 API 호출을 트랜잭션 밖으로 분리하면,
PG API 실패 시 재고를 복구하는 보상 트랜잭션이 필요해진다.

그런데 보상 트랜잭션 자체가 실패하면 어떻게 되는가?

```
TX1 커밋 (재고 감소)
  ↓
PG API 호출 → 실패
  ↓
보상 TX (재고 복구) → DB 데드락 or 서버 다운 → 실패
  ↓
재고는 감소되었는데 결제는 실패 → 유령 재고 문제
```

이것이 이중 장애(Double Failure)다. 단순 보상 트랜잭션만으로는 최종 일관성을 보장할 수 없다.

---

## 이전 설계 vs 현재 설계

### 이전 설계: payment_process 작업 테이블

별도 `payment_process` 테이블에 `PROCESSING` 상태의 작업을 기록하고,
복구 스케줄러가 이를 주기적으로 조회하여 재처리하는 방식이었다.

```mermaid
graph TD
    classDef standard fill: #F5F5F5, stroke: #333, color: #000
    classDef process fill: #E1F5FF, stroke: #0078D4, color: #000
    classDef decision fill: #FFF2CC, stroke: #D79B00, color: #000
    classDef success fill: #E8F5E9, stroke: #2E7D32, color: #000
    classDef fail fill: #F8CECC, stroke: #B85450, color: #000

    subgraph sg1 ["1단계: 작업 생성 및 재고 차감 (Transaction 1)"]
        A["요청 시작"]:::standard --> B{"트랜잭션 시작"}:::decision
        B --> C["작업 테이블에 'PROCESSING' 상태로 기록 생성"]:::process
        C --> D["재고 테이블에서 수량 차감"]:::process
        D --> E{"트랜잭션 커밋"}:::decision
    end

    E -- " 성공 " --> F["2단계: 외부 PG사 결제 처리"]:::standard
    F --> G{결제 성공 여부 확인}:::decision

    subgraph sg3 ["3단계: 작업 완료 (Transaction 2)"]
        G -- " Yes " --> H_Success["트랜잭션 시작"]:::decision
        H_Success --> I_Success["작업 상태를 'COMPLETED'로 업데이트"]:::success
        I_Success --> J_Success["주문 상태를 '결제 완료'로 변경"]:::success
        J_Success --> K_Success["트랜잭션 커밋"]:::decision
        K_Success --> L_End["종료"]:::standard
        G -- " No " --> H_Fail["트랜잭션 시작"]:::decision
        H_Fail --> I_Fail["작업 상태를 'FAILED'로 업데이트"]:::fail
        I_Fail --> J_Fail["[보상 트랜잭션] 차감했던 재고 복구"]:::fail
        J_Fail --> K_Fail["트랜잭션 커밋"]:::decision
        K_Fail --> L_End
    end

    subgraph sg_recovery ["장애 복구 로직"]
        Z["복구 로직 시작"]:::standard --> Y["작업 테이블에서 'PROCESSING' 상태인 항목 조회"]:::process
        Y --> X{"PG사에 실제 결제 성공 여부 확인 또는 승인 요청"}:::decision
        X -- " 결제 성공 " --> H_Success
        X -- " 결제 실패 " --> H_Fail
    end
```

**이 설계의 한계**: `payment_process` 테이블이 도메인 로직과 결합되어, Outbox 패턴으로 전환하면서 역할이 중복되어 제거됐다.

---

### 현재 설계: PaymentOutbox + 복구 사이클 기반 보상 TX

현재는 `PaymentOutbox`가 결제 처리 상태를 추적하는 역할을 겸한다.
`PENDING` 상태의 Outbox 레코드가 곧 "아직 완료되지 않은 작업"을 의미하며,
보상 트랜잭션도 Outbox 상태와 연계하여 처리된다.

보상 TX 실행은 `PaymentTransactionCoordinator.executePaymentFailureCompensationWithOutbox()`가 담당하며,
`OutboxProcessingService.process()`의 복구 사이클에서 `RecoveryDecision.COMPLETE_FAILURE` 결정 시 호출된다.

---

## 보상 TX 실행 흐름

`executePaymentFailureCompensationWithOutbox()`는 단일 `@Transactional` 내에서 다음을 수행한다.

```mermaid
flowchart TD
    classDef action fill: #EBF5FB, color: #21618C, stroke: #3498DB
    classDef check fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef exec fill: #FADBD8, color: #7B241C, stroke: #E74C3C
    classDef skip fill: #F5F5F5, color: #616161, stroke: #9E9E9E
    classDef done fill: #D5F5E3, color: #0E6251, stroke: #28B463
    START["COMPLETE_FAILURE 결정\n(OutboxProcessingService)"] --> TX["@Transactional 시작"]:::action
    TX --> R1["freshOutbox = findByOrderId(orderId)\nDB에서 Outbox 재조회"]:::action
    R1 --> R2["freshEvent = getPaymentEventByOrderId(orderId)\nDB에서 PaymentEvent 재조회"]:::action
    R2 --> G1{"nOutbox == IN_FLIGHT?"}:::check
    G1 -- " NO " --> SKIP["재고 복원 skip\n(warn 로그)"]:::skip
    G1 -- " YES " --> G2{"PaymentEvent 비종결?"}:::check
    G2 -- " NO " --> SKIP
    G2 -- " YES " --> RESTORE["increaseStockForOrders()\n재고 복원 수행"]:::exec
    RESTORE --> OUTBOX["freshOutbox.toFailed()\nOutbox → FAILED"]:::exec
    SKIP --> OUTBOX_CHECK{"Outbox가\nIN_FLIGHT인가?"}:::check
    OUTBOX_CHECK -- " YES " --> OUTBOX
    OUTBOX_CHECK -- " NO " --> EVENT
    OUTBOX --> EVENT["markPaymentAsFail()\nPaymentEvent → FAILED"]:::done
    EVENT --> COMMIT["TX COMMIT"]:::done
```

핵심은 TX 시작 시점에 Outbox와 PaymentEvent를 DB에서 다시 조회하여 최신 상태 기준으로 가드를 판정한다는 점이다. `process()` 진입 시 로드한 객체가 아닌 fresh 객체를 사용하므로,
동시 Worker 경합으로 상태가 변경된 경우에도 안전하다.

### 코드 참조

```
PaymentTransactionCoordinator.executePaymentFailureCompensationWithOutbox()
├─ paymentOutboxUseCase.findByOrderId(orderId)       ← TX 내 Outbox 재조회
├─ paymentLoadUseCase.getPaymentEventByOrderId()     ← TX 내 Event 재조회
├─ 재고 복구 가드: outboxInFlight && eventNonTerminal
│   ├─ 충족 → orderedProductUseCase.increaseStockForOrders()
│   └─ 미충족 → skip (warn 로그)
├─ outboxInFlight → freshOutbox.toFailed() + save()
└─ paymentCommandUseCase.markPaymentAsFail()
```

---

## 재고 복구 가드 — 이중 조건

보상 트랜잭션은 재고를 복원하는 되돌릴 수 없는 작업이므로, 실행 전에 이중 조건 가드로 데이터 정상 상태를 확인한다.
상세 설계와 상태 전환 규칙은 [결제 상태 관리](state-management)의 "재고 복구 가드" 섹션을 참고한다.

| 조건                  | 검사 대상                                  | 목적                                             |
|---------------------|----------------------------------------|------------------------------------------------|
| Outbox == IN_FLIGHT | `freshOutbox.getStatus()`              | 현재 Worker가 정당하게 선점한 건인지 확인                     |
| PaymentEvent 비종결    | `!freshEvent.getStatus().isTerminal()` | 이미 DONE/FAILED/QUARANTINED로 종결된 건의 재고를 건드리지 않음 |

가드가 필요한 이유:

- **정상 흐름**: `claimToInFlight`의 원자적 선점(`UPDATE ... WHERE status='PENDING'`)이 중복 진입을 원천 차단
- **비정상 데이터**: IN_FLIGHT 타임아웃 복구(`OutboxWorker`가 설정된 타임아웃 초과 건을 PENDING으로 복구) 후, 원래 Worker가 뒤늦게 보상 TX에 도달했을 때 다른 Worker가 이미
  처리를 완료한 상태일 수 있음
- **서버 크래시 후 재시작**: 복구 사이클이 재진입하면서 이전 사이클의 부분 완료 상태와 충돌할 수 있음

---

## 이중 장애 시나리오별 복구 경로

### 시나리오 1: DB 데드락으로 보상 TX 실패

```
Worker A: COMPLETE_FAILURE 결정 → executePaymentFailureCompensationWithOutbox() → DB 데드락 → TX 롤백
```

Outbox는 여전히 `IN_FLIGHT` 상태로 남아 있다. `OutboxWorker`가 설정된 타임아웃 경과 후 `IN_FLIGHT` 타임아웃을 감지하여 `PENDING`으로 복구하고,
다음 복구 사이클에서 `process()`가 재호출된다. PG 상태 재조회 후 동일한 `COMPLETE_FAILURE` 결정이 내려지며 보상 TX가 재실행된다.

### 시나리오 2: 서버 크래시 (보상 TX 도중)

```
Worker: COMPLETE_FAILURE 결정 → executePaymentFailureCompensationWithOutbox() 진입 → 서버 크래시
```

미커밋 TX는 DB에 의해 자동 롤백된다. 서버 재시작 후 `OutboxWorker`가 `IN_FLIGHT` 타임아웃 레코드를 `PENDING`으로 복구하고, 복구 사이클이 정상 재개된다. TX1에서 생성된
Outbox `PENDING` 레코드가 서버 크래시에도 살아남는 것이 핵심이다.

### 시나리오 3: PG 응답 불명확 (승인 요청 후 타임아웃)

```
Worker: ATTEMPT_CONFIRM → PG confirm 호출 → 타임아웃 (PaymentTossRetryableException)
```

`RecoveryDecision.fromException()`이 `RETRY_LATER`를 반환한다. 한도 미소진 시 `executePaymentRetryWithOutbox()`로 `nextRetryAt`을 설정하고
다음 틱에 재시도한다. 한도 소진 시 FCG(격리 전 최종 확인)로 진입하여 PG 상태를 1회 더 확인한 후, 판단 불가면 `QUARANTINED`로 격리한다. 격리 시에는 재고를 복원하지 않는다 — PG에서 실제로
승인이 완료되었을 가능성이 있기 때문이다.

### 시나리오 4: 동시 Worker 중복 처리 시도

```
Worker A: claimToInFlight 성공 → PG 조회 중 (느림)
OutboxWorker: 타임아웃 경과 → IN_FLIGHT 타임아웃 → PENDING 복구
Worker B: claimToInFlight 성공 → COMPLETE_FAILURE → 보상 TX 실행 완료
Worker A: (뒤늦게) COMPLETE_FAILURE → 보상 TX 진입
```

Worker A가 보상 TX에 진입해도, 재고 복구 가드가 `freshOutbox`와 `freshEvent`를 DB에서 재조회한다. Worker B가 이미 Outbox를 `FAILED`, PaymentEvent를
`FAILED`로 전환했으므로:

- 가드 조건 1(`Outbox == IN_FLIGHT`) 또는 가드 조건 2(`PaymentEvent 비종결`) 중 하나가 거짓
- 재고 복원이 skip되어 이중 복원을 차단

```mermaid
sequenceDiagram
    participant WA as Worker A
    participant WB as Worker B
    participant DB
    participant OW as OutboxWorker
    WA ->> DB: claimToInFlight (성공)
    Note over WA: PG 조회 중 (지연)
    OW ->> DB: IN_FLIGHT 타임아웃 감지
    OW ->> DB: Outbox → PENDING 복구
    WB ->> DB: claimToInFlight (성공)
    WB ->> DB: 보상 TX 실행 (재고 복원 + FAILED)
    Note over DB: Outbox=FAILED, Event=FAILED
    WA ->> DB: 보상 TX 진입 — freshOutbox 재조회
    Note over WA: 재고 복구 가드: Outbox != IN_FLIGHT → 재고 복원 skip
```

---

## 격리 전 최종 확인(FCG)과 보상 TX의 관계

재시도 한도가 소진되면 `OutboxProcessingService.handleFinalConfirmationGate()`가 발동한다. FCG는 `getStatusByOrderId`를
`retryCount=0, maxRetries=1`로 1회 재호출하여, 마지막 요청이 성공했을 가능성을 최종 확인한다.

| FCG 결과           | 후속 처리                                           | 보상 TX 실행 여부    |
|------------------|-------------------------------------------------|----------------|
| COMPLETE_SUCCESS | `executePaymentSuccessCompletionWithOutbox()`   | 실행 안 함         |
| COMPLETE_FAILURE | `executePaymentFailureCompensationWithOutbox()` | 실행 (재고 복구 가드 적용) |
| 그 외 (판단 불가)      | `executePaymentQuarantineWithOutbox()`          | 실행 안 함 (재고 보존) |

FCG에서 판단 불가 시 재고를 복원하지 않고 `QUARANTINED`로 격리하는 이유: PG에서 실제로 승인이 완료되었을 수 있으며, 이 상태에서 재고를 복원하면 "결제 성공 + 재고 복원"이라는 더 심각한
불일치가 발생한다. 관리자가 PG 대시보드를 확인한 뒤 수동으로 판단하는 것이 안전하다.

FCG 발동 조건과 복구 사이클 전체 플로우는 [결제 상태 관리](state-management.md)의 "격리 전 최종 확인" 및 "복구 사이클 전체 플로우" 섹션을 참고한다.

---

## 최종 일관성 보장 원리

완전한 원자성을 보장할 수 없는 분산 환경에서 최종 일관성을 달성하는 구조적 원리:

1. **작업 상태를 DB에 기록**: TX1에서 `PaymentOutbox` PENDING 레코드가 함께 생성되므로, 서버가 다운되어도 재시작 후 미완료 작업을 재조회할 수 있다
2. **멱등한 복구 사이클**: `claimToInFlight`의 원자적 선점과 재고 복구 가드의 이중 조건 검사로, 동일 건을 여러 번 처리해도 재고가 한 번만 복원된다
3. **PG 상태 선행 조회**: `RecoveryDecision.from()`이 PG 상태를 먼저 확인하여 실제로 실패가 확정된 경우에만 보상 TX를 실행한다. 불필요한 취소를 방지한다
4. **타임아웃 자동 복구**: `OutboxWorker`가 IN_FLIGHT 상태가 설정된 타임아웃을 초과한 건을 PENDING으로 복구하여, Worker 비정상 종료 시에도 복구 사이클이 재개된다
5. **FCG 안전망**: 한도 소진 시에도 PG 상태를 1회 더 확인하여 성공 건의 오실패 처리를 방지한다

---

## 설계 결정 요약

| 결정                                  | 이유                                                                               |
|-------------------------------------|----------------------------------------------------------------------------------|
| 재고 복구 가드 — TX 내 Outbox/Event 재조회    | `process()` 진입 시 로드한 stale 객체가 아닌 최신 DB 상태로 판정하여, 동시성 경합에서 재고 이중 복원을 차단          |
| 가드 미충족 시 재고 skip + Outbox/Event는 종결 | 재고만 보호하되 상태 전이는 멱등하게 수행하여 레코드가 미결로 남지 않도록 함                                      |
| FCG 판단 불가 시 재고 복원 금지                | PG 승인 성공 가능성이 남아 있을 때 재고를 복원하면 "결제 성공 + 재고 복원" 불일치가 발생하므로, 관리자 개입까지 현 상태를 보존     |
| 보상 TX를 별도 TX 메서드로 분리                | `PaymentTransactionCoordinator`에 TX 경계를 집중하여 경계 파악이 용이하고, 개별 use-case의 TX 중첩을 방지 |
| IN_FLIGHT 타임아웃 기반 복구                 | Worker 비정상 종료 시에도 복구 사이클이 자동 재개되며, 정상 처리 중인 건을 너무 빠르게 빼앗지 않도록 `application.yml`에서 조정 가능 |
| `RecoveryDecision` 값 객체로 결정 집중      | 보상 TX 실행 여부를 포함한 모든 복구 분기가 한 곳에 집중되어 Spring 의존 없이 순수 테스트 가능                      |
| `markPaymentAsFail`은 종결 시 no-op     | 이미 DONE/FAILED/QUARANTINED인 건에 대해 `fail()`이 호출되어도 상태가 변경되지 않아 멱등성 확보             |

---

## 관련 문서

- [트랜잭션 범위 최소화](tx-scope) — TX 분리로 보상 TX가 필요해진 배경
- [재시도 복구 로직](retry-recovery) — RetryPolicy, 백오프 전략, 복구 스케줄러 구성
- [결제 상태 관리](state-management) — PaymentEvent/PaymentOutbox 상태 머신, 재고 복구 가드 상세, FCG, 복구 사이클 전체 플로우

---

## 참고

- 블로그 포스트: [보상 트랜잭션 실패 상황 극복 가능한 결제 플로우 설계](https://hyoguoo.github.io/blog/payment-compensation-transaction)

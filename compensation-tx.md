# 보상 TX 실패 대응 — 이중 장애 상황의 최종 일관성 확보

> Phase 4 · 데이터 정합성 심화 및 중복 제어

> ⚠️ **Phase 4 시점 — 이후 변화**: MSA 분리 후 재고 복구는 product-service 호출 (cross-service Kafka 이벤트) 로 진화했다.
> 단일 모듈 내 보상에서 분산 보상 흐름으로.  
> 현재 시스템은
> [event-driven-choreography](event-driven-choreography) /
> [message-delivery-and-dedupe](message-delivery-and-dedupe)
> 참고.

---

## 문제 배경

트랜잭션 범위 최소화([tx-scope](tx-scope) 참고)로 외부 API 호출을 트랜잭션 밖으로 분리하면,
PG API 실패 시 재고를 복구하는 보상 TX가 필요해진다.

그런데 보상 TX 자체가 실패하면 유령 재고 문제가 발생한다.

```
TX1 커밋 (재고 감소)
  ↓
PG API 호출 → 실패
  ↓
보상 TX (재고 복구) → DB 데드락 or 서버 다운 → 실패
  ↓
재고는 감소되었는데 결제는 실패 → 유령 재고 문제
```

이중 장애(Double Failure) 문제가 발생하면서, 단순 보상 TX만으로는 최종 일관성을 보장할 수 없다.

---

## 설계 : payment_process 작업 테이블

별도 `payment_process` 테이블에 `PROCESSING` 상태의 작업을 기록하고,
복구 스케줄러가 이를 주기적으로 조회하여 재처리하는 방식이었다.

```mermaid
graph TD
    classDef standard fill: #F5F5F5,stroke: #333,color: #000
    classDef process fill: #E1F5FF,stroke: #0078D4,color: #000
    classDef decision fill: #FFF2CC,stroke: #D79B00,color: #000
    classDef success fill: #E8F5E9,stroke: #2E7D32,color: #000
    classDef fail fill: #F8CECC,stroke: #B85450,color: #000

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

추후에 `PaymentOutbox` 테이블이 추가되고, Outbox 패턴으로 전환하면서 역할이 중복되어 제거됐다.

---

### 설계 변경: PaymentOutbox + 복구 사이클 기반 보상 TX

Phase 5 `PaymentOutbox`가 추가되면서, 결제 처리 상태를 추적하는 역할을 겸하게 됐다.
`PENDING` 상태의 Outbox 레코드가 곧 "아직 완료되지 않은 작업"을 의미하며, 보상 TX도 Outbox 상태와 연계하여 처리된다.

보상 TX는 복구 사이클이 **결제 실패 확정(`COMPLETE_FAILURE`)** 결정을 내릴 때 실행된다.

---

## 보상 TX 실행 흐름

```mermaid
flowchart TD
    classDef action fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef check fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef exec fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef skip fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    classDef done fill: #D5F5E3,color: #0E6251,stroke: #28B463
    START["결제 실패 확정\n(보상 TX 진입)"] --> TX["보상 트랜잭션 시작"]:::action
    TX --> R1["Outbox 최신 상태 재조회"]:::action
    R1 --> R2["결제 이벤트 최신 상태 재조회"]:::action
    R2 --> G1{"재고 복구 가드 1\nOutbox = IN_FLIGHT 인가?"}:::check
    G1 -- " 아니오 " --> SKIP["재고 복구 건너뜀\n(다른 Worker가 이미 처리)"]:::skip
    G1 -- " 예 " --> G2{"재고 복구 가드 2\n결제 이벤트가 비종결인가?"}:::check
    G2 -- " 아니오 " --> SKIP
    G2 -- " 예 " --> RESTORE["주문 수량만큼 재고 복구"]:::exec
    RESTORE --> OUTBOX["Outbox → FAILED"]:::exec
    SKIP --> OUTBOX_CHECK{"Outbox 종결 필요?\n(아직 IN_FLIGHT)"}:::check
    OUTBOX_CHECK -- " 예 " --> OUTBOX
    OUTBOX_CHECK -- " 아니오 " --> EVENT
    OUTBOX --> EVENT["결제 이벤트 → FAILED\n(이미 종결됐다면 멱등 no-op)"]:::done
    EVENT --> COMMIT["보상 트랜잭션 커밋"]:::done
```

핵심은 보상 TX 시작 시점에 Outbox와 결제 이벤트를 DB에서 다시 조회하여 최신 상태 기준으로 가드를 판정한다는 점이다.
복구 사이클 진입 시점에 로드한 stale 객체가 아닌 재조회된 fresh 객체를 사용하므로, 동시 Worker 경합으로 상태가 변경된 경우에도 안전하다.

---

## 재고 복구 가드 — 결제 이벤트 상태가 최종 권위

재고 복구는 되돌릴 수 없는 작업이다. **"이 건의 재고를 지금 만져도 되는가?"** 의 최종 답은 결제 이벤트 상태에 의존한다.
Outbox 상태는 동시 Worker 경합을 막는 운영적 장치일 뿐, 재고 복구의 의미적 정당성은 결제 이벤트가 비종결인지에 달려 있다.

| 가드                 | 검사 대상              | 역할                                            |
|--------------------|--------------------|-----------------------------------------------|
| Outbox = IN_FLIGHT | 재조회한 Outbox 상태     | 선점 정합성 — 현재 Worker가 정당하게 선점한 건인지 확인           |
| **결제 이벤트 비종결**     | 재조회한 결제 이벤트의 종결 여부 | **재고 복구 정당성 — 결제 이벤트가 아직 종결되지 않은 건만 재고를 건드림** |

### 왜 결제 이벤트 상태가 핵심인가

재고를 만져도 되는지의 답은 결국 "이 결제가 비즈니스적으로 종결됐는가" 다. 결제 이벤트가 종결됐다면 재고는 어떤 경로로든 이미 결판이 난 상태이며, 임의 복구는 데이터 불일치를 만든다.

| 결제 이벤트 상태     | 재고 복구 시 결과                                     |
|---------------|------------------------------------------------|
| `DONE`        | 결제 성공인데 재고 복구 → 이중 손실 (가장 심각한 불일치)             |
| `FAILED`      | 다른 복구 사이클에서 이미 복구됐을 가능성 → 이중 복구                |
| `QUARANTINED` | FCG에서 의도적으로 재고를 보존하고 격리한 상태 → 임의 복구는 격리 결정 무력화 |
| 비종결 (READY 등) | 재고 복구 정당 — 보상 TX의 본래 의도와 일치                    |

### 가드가 필요한 이유

- **정상 흐름**: PENDING → IN_FLIGHT 원자적 선점(SQL UPDATE의 단일 row 조건)이 중복 진입을 원천 차단 → Outbox 가드 단계에서 이미 보호됨
- **비정상 데이터**: IN_FLIGHT 타임아웃 복구 후 원래 Worker가 뒤늦게 보상 TX에 도달했을 때, 다른 Worker가 이미 결제 이벤트를 종결한 상태일 수 있음
- **서버 크래시 후 재시작**: 복구 사이클이 재진입하면서 이전 사이클의 부분 완료 상태와 충돌할 수 있음 → 결제 이벤트의 종결 여부를 보고 안전하게 분기

---

## 이중 장애 시나리오별 복구 경로

### 시나리오 1: DB 데드락으로 보상 TX 실패

```
Worker A: 결제 실패 확정 결정 → 보상 TX 진입 → DB 데드락 → TX 롤백
```

Outbox는 여전히 `IN_FLIGHT` 상태로 남아 있다. OutboxWorker가 타임아웃 경과를 감지해 `PENDING`으로 되돌리고,
다음 복구 사이클에서 보상 TX가 재진입된다. PG 상태 재조회 후 동일한 결제 실패 확정 결정이 내려지며 보상 TX가 재실행된다.

### 시나리오 2: 서버 크래시 (보상 TX 도중)

```
Worker: 결제 실패 확정 결정 → 보상 TX 진입 → 서버 크래시
```

미커밋 TX는 DB에 의해 자동 롤백된다. 서버 재시작 후 OutboxWorker가 `IN_FLIGHT` 타임아웃 레코드를 `PENDING`으로 되돌리고, 복구 사이클이 정상 재개된다.
TX1에서 생성된 Outbox `PENDING` 레코드가 서버 크래시에도 살아남는 것이 핵심이다.

### 시나리오 3: PG 응답 불명확 (승인 요청 후 타임아웃)

```
Worker: PG 승인 요청 시도 → 타임아웃 (재시도 가능 예외)
```

복구 결정으로 `RETRY_LATER`가 산출된다. 한도 미소진 시 다음 재시도 시각을 예약하고 다음 틱에 재시도한다.
한도 소진 시 FCG(격리 전 최종 확인)로 진입하여 PG 상태를 1회 더 확인한 후, 판단 불가면 `QUARANTINED`로 격리한다.
격리 시에는 재고를 복구하지 않는다 — PG에서 실제로 승인이 완료되었을 가능성이 있기 때문이다.

### 시나리오 4: 동시 Worker 중복 처리 시도

```
Worker A: IN_FLIGHT 선점 성공 → PG 조회 중 (느림)
OutboxWorker: IN_FLIGHT 타임아웃 감지 → PENDING으로 되돌림
Worker B: IN_FLIGHT 선점 성공 → 결제 실패 확정 → 보상 TX 실행 완료
Worker A: (뒤늦게) 결제 실패 확정 → 보상 TX 진입
```

Worker A가 보상 TX에 진입해도, 재고 복구 가드가 Outbox와 결제 이벤트를 DB에서 재조회한다. Worker B가 이미 결제 이벤트를 `FAILED`로 종결했으므로:

- Outbox 가드(= IN_FLIGHT)가 가장 먼저 거짓이 되어 fast-fail로 차단
- 설령 Outbox 가드를 통과했더라도, **결제 이벤트가 종결됐다는 사실**이 재고 복구의 정당성을 부정 → 마지막 안전망에서 차단
- 두 가드 모두에서 "재고는 결제 이벤트 상태가 비종결일 때만 만진다" 는 원칙이 일관되게 작동하여 이중 복구를 차단

```mermaid
sequenceDiagram
    participant WA as Worker A
    participant WB as Worker B
    participant DB
    participant OW as OutboxWorker
    WA ->> DB: IN_FLIGHT 선점 (성공)
    Note over WA: PG 조회 중 (지연)
    OW ->> DB: IN_FLIGHT 타임아웃 감지
    OW ->> DB: Outbox → PENDING 되돌림
    WB ->> DB: IN_FLIGHT 선점 (성공)
    WB ->> DB: 보상 TX 실행 (재고 복구 + FAILED)
    Note over DB: Outbox=FAILED, Event=FAILED
    WA ->> DB: 보상 TX 진입 — Outbox 재조회
    Note over WA: 재고 복구 가드: Outbox ≠ IN_FLIGHT → 재고 복구 건너뜀
```

---

## 격리 전 최종 확인(FCG)과 보상 TX의 관계

재시도 한도가 소진되면 FCG가 발동한다. FCG는 PG 상태 조회를 재시도 없이 1회만 호출하여, 마지막 요청이 성공했을 가능성을 최종 확인한다.

| FCG 결과           | 후속 처리                  | 보상 TX 실행 여부 |
|------------------|------------------------|-------------|
| COMPLETE_SUCCESS | 결제 성공 완료 처리 (재고 보존)    | 실행 안 함      |
| COMPLETE_FAILURE | 보상 TX 실행 (재고 복구 가드 적용) | 실행          |
| 그 외 (판단 불가)      | 격리 처리 (재고 보존)          | 실행 안 함      |

FCG에서 판단 불가 시 재고를 복구하지 않고 `QUARANTINED`로 격리하는 이유: PG에서 실제로 승인이 완료되었을 수 있으며
이 상태에서 재고를 복구하면 "결제 성공 + 재고 복구"라는 더 심각한 불일치가 발생한다.
관리자가 PG 대시보드를 확인한 뒤 수동으로 판단하는 것이 안전하다.

FCG 발동 조건과 복구 사이클 전체 플로우는 [결제 상태 관리](state-management.md)의 "격리 전 최종 확인" 및 "복구 사이클 전체 플로우" 섹션을 참고한다.

---

## 최종 일관성 보장 원리

완전한 원자성을 보장할 수 없는 분산 환경에서 최종 일관성을 달성하는 구조적 원리:

1. **작업 상태를 DB에 기록**: TX1에서 Outbox PENDING 레코드가 함께 생성되므로, 서버가 다운되어도 재시작 후 미완료 작업을 재조회할 수 있다
2. **재고 복구는 결제 이벤트 상태에 종속**: 재고를 만지는 순간의 정당성은 결제 이벤트가 비종결일 때만 성립한다.
    - 종결된 건은 어떤 경로로든 재고 복구가 일어나지 않는다.
    - PENDING → IN_FLIGHT 원자적 선점은 빠른 fast-fail 펜스, 결제 이벤트 비종결 검사는 의미적 최종 권위로서 함께 작동해 동일 건을 여러 번 처리해도 재고가 한 번만 복구되도록 보장한다
3. **PG 상태 선행 조회**: 복구 결정이 PG 상태를 먼저 확인하여 실제로 실패가 확정된 경우에만 보상 TX를 실행한다. 불필요한 취소를 방지한다
4. **타임아웃 자동 복구**: OutboxWorker가 IN_FLIGHT 타임아웃을 초과한 건을 PENDING으로 되돌려, Worker 비정상 종료 시에도 복구 사이클이 재개된다
5. **FCG 안전망**: 한도 소진 시에도 PG 상태를 1회 더 확인하여 성공 건의 오실패 처리를 방지한다

---

## 설계 결정 요약

| 결정                                    | 이유                                                                                      |
|---------------------------------------|-----------------------------------------------------------------------------------------|
| 재고 복구 가드 — TX 내 Outbox/Event 재조회      | 복구 사이클 진입 시 로드한 stale 객체가 아닌 최신 DB 상태로 판정하여, 동시성 경합에서 재고 이중 복구를 차단                      |
| 가드 미충족 시 재고 복구 건너뜀 + Outbox/Event는 종결 | 재고만 보호하되 상태 전이는 멱등하게 수행하여 레코드가 미결로 남지 않도록 함                                             |
| FCG 판단 불가 시 재고 복구 금지                  | PG 승인 성공 가능성이 남아 있을 때 재고를 복구하면 "결제 성공 + 재고 복구" 불일치가 발생하므로, 관리자 개입까지 현 상태를 보존            |
| 보상 TX를 별도 TX 메서드로 분리                  | TX 경계를 한 곳으로 집중하여 경계 파악이 용이하고, 개별 use-case의 TX 중첩을 방지                                   |
| IN_FLIGHT 타임아웃 기반 복구                  | Worker 비정상 종료 시에도 복구 사이클이 자동 재개되며, 정상 처리 중인 건을 너무 빠르게 빼앗지 않도록 `application.yml`에서 조정 가능 |
| 복구 결정을 값 객체로 집중                       | 보상 TX 실행 여부를 포함한 모든 복구 분기가 한 곳에 모여 Spring 의존 없이 순수 테스트 가능                               |
| 결제 이벤트 실패 처리는 종결 시 no-op              | 이미 DONE/FAILED/QUARANTINED인 건에 대한 실패 처리 호출이 상태를 변경하지 않아 멱등성 확보                          |

---

## 관련 문서

- [트랜잭션 범위 최소화](tx-scope) — TX 분리로 보상 TX가 필요해진 배경
- [재시도 복구 로직](retry-recovery) — RetryPolicy, 백오프 전략, 복구 스케줄러 구성
- [결제 상태 관리](state-management) — PaymentEvent/PaymentOutbox 상태 머신, 재고 복구 가드 상세, FCG, 복구 사이클 전체 플로우

---

## 참고

- 블로그 포스트: [보상 트랜잭션 실패 상황 극복 가능한 결제 플로우 설계](https://hyoguoo.github.io/blog/payment-compensation-transaction)

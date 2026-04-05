# 보상 TX 실패 대응 — 이중 장애 상황의 최종 일관성 확보

> Phase 4 · 데이터 정합성 심화 및 중복 제어

---

## 문제 배경

트랜잭션 범위 최소화([tx-scope](tx-scope.md) 참고)로 외부 API 호출을 트랜잭션 밖으로 분리하면,
Toss API 실패 시 재고를 복구하는 보상 트랜잭션이 필요해진다.

그런데 보상 트랜잭션 자체가 실패하면 어떻게 되는가?

```
TX1 커밋 (재고 감소)
  ↓
Toss API 호출 → 실패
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
        A["요청 시작"]:::standard --> B{"Tx START"}:::decision
        B --> C["1. payment_process 테이블에<br/>'PROCESSING' 상태로 작업 INSERT"]:::process
        C --> D["2. stock 테이블 재고 차감"]:::process
        D --> E{"Tx COMMIT"}:::decision
    end

    E -- " 성공 " --> F["2단계: 외부 PG사 결제 처리"]:::standard
    F --> G{결제 성공?}:::decision

    subgraph sg3 ["3단계: 작업 완료 (Transaction 2)"]
        G -- " Yes " --> H_Success["Tx START"]:::decision
        H_Success --> I_Success["payment_process 상태 'COMPLETED'로 UPDATE"]:::success
        I_Success --> J_Success["orders 테이블 상태 '결제 완료'로 변경"]:::success
        J_Success --> K_Success["Tx COMMIT"]:::decision
        K_Success --> L_End["종료"]:::standard
        G -- " No " --> H_Fail["Tx START"]:::decision
        H_Fail --> I_Fail["payment_process 상태 'FAILED'로 UPDATE"]:::fail
        I_Fail --> J_Fail["[보상 트랜잭션]<br/>차감했던 재고 복구"]:::fail
        J_Fail --> K_Fail["Tx COMMIT"]:::decision
        K_Fail --> L_End
    end

    subgraph sg_recovery ["장애 복구 로직"]
        Z["복구 로직 시작"]:::standard --> Y["payment_process 테이블에서<br/>'PROCESSING' 상태인 작업 조회"]:::process
        Y --> X{"PG사에 실제 결제 성공 여부 조회 or 승인 요청"}:::decision
        X -- " 결제 성공 상태 " --> H_Success
        X -- " 결제 실패 상태 " --> H_Fail
    end
```

**이 설계의 한계**: `payment_process` 테이블이 도메인 로직과 결합되어, Outbox 패턴으로 전환하면서 역할이 중복되어 제거됐다.

---

### 현재 설계: PaymentOutbox + 스케줄러 기반 복구

현재는 `PaymentOutbox`가 결제 처리 상태를 추적하는 역할을 겸한다.
`PENDING` 상태의 Outbox 레코드가 곧 "아직 완료되지 않은 작업"을 의미하며,
보상 트랜잭션도 Outbox 상태와 연계하여 처리된다.

```
PaymentEvent (DONE / FAILED)
PaymentOutbox (PENDING / IN_FLIGHT / DONE)

PENDING이 일정 시간 지나도 DONE이 되지 않으면
  → PaymentScheduler가 재처리 시도
  → Toss API 재조회 후 성공이면 DONE, 실패 확정이면 보상 TX
```

복구 스케줄러(`PaymentScheduler`)가 `UNKNOWN` 상태 결제를 주기적으로 재처리하면서,
보상 트랜잭션 실패도 다음 사이클에서 자동 재시도된다.

---

## 최종 일관성 보장 원리

완전한 원자성을 보장할 수 없는 분산 환경에서 최종 일관성을 달성하는 원리:

1. **작업 상태를 DB에 기록**: 서버가 다운되어도 재시작 후 미완료 작업을 재조회 가능
2. **멱등한 보상 트랜잭션**: 재고 복구를 여러 번 실행해도 동일한 결과 (중복 복구 방지)
3. **PG 상태 재조회**: 보상 전에 Toss API에 실제 상태를 재확인하여 불필요한 취소 방지

---

## 참고

- 블로그 포스트: [보상 트랜잭션 실패 상황 극복 가능한 결제 플로우 설계](https://hyoguoo.github.io/blog/payment-compensation-transaction)
- 관련 문서: [트랜잭션 범위 최소화](tx-scope.md) · [재시도 복구 로직](retry-recovery.md)

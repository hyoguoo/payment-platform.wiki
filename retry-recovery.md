# 상태 기반 복구 모델 및 재시도 로직

> Phase 2 · 결합도 해소 및 자가 복구력

> ⚠️ **Phase 2 시점 — 이후 진화함**: 이 문서는 Phase 2에서 최초 도입한 복구 모델을 다룬다. Phase 5 (RecoveryDecision + FCG 도입) → Phase 6 (MSA 분리 + 두 layer 재시도 정책 비대칭) 으로 전면 진화. `UNKNOWN` → `RETRYING`, 하드코딩 재시도 한도 → `RetryPolicy` 도메인 객체, 고정 폴링 → FIXED/EXPONENTIAL 백오프로 대체. payment-service 는 Kafka publish 실패에, pg-service 는 vendor 호출 실패에 각자 다른 정책 적용. 현재 시스템 토폴로지는 [architecture](architecture), 메시지 멱등 / DLQ 는 [message-delivery-and-dedupe](message-delivery-and-dedupe) 참고.

---

## 문제 배경

PG API 호출이 외부 장애(타임아웃, 네트워크 단절 등)로 실패하면 결제가 중간 상태에서 멈춘다.

1. **재시도 없이 실패 처리**: 고객의 결제 시도가 영구 유실되고, 재고는 감소된 채로 남음
2. **무제한 재시도**: PG 장애 시 요청 폭증을 야기하고, 실제 실패 건에 대해서도 계속 시도
3. **중간 상태 식별 불가**: 결제가 성공인지 실패인지 알 수 없는 상태를 구분할 방법이 없음

---

## 상태 머신 설계

결제 이벤트의 상태 전환을 명시적으로 정의하여, 어느 상태에서 재시도가 가능한지 코드로 표현한다.

```mermaid
stateDiagram-v2
    classDef ready fill: #D6EAF8, color: #1B4F72, stroke: #2E86C1
    classDef inprogress fill: #FEF9E7, color: #7D6608, stroke: #F1C40F
    classDef unknown fill: #FEF5E7, color: #7E5109, stroke: #F39C12
    classDef done fill: #D5F5E3, color: #0E6251, stroke: #28B463
    classDef failed fill: #FADBD8, color: #7B241C, stroke: #E74C3C
    [*] --> READY: checkout 완료
    READY --> IN_PROGRESS: PG 승인 요청
    IN_PROGRESS --> DONE: 승인 성공
    IN_PROGRESS --> FAILED: non-retryable 오류
    IN_PROGRESS --> UNKNOWN: retryable 오류
    UNKNOWN --> DONE: 재시도 성공
    UNKNOWN --> FAILED: 한도 초과 또는 non-retryable
    UNKNOWN --> UNKNOWN: 한도 내 재시도
    DONE --> [*]
    FAILED --> [*]
    class READY ready
    class IN_PROGRESS inprogress
    class UNKNOWN unknown
    class DONE done
    class FAILED failed
```

| 상태            | 의미                           | 재시도 가능 |
|---------------|------------------------------|:------:|
| `READY`       | Checkout 완료, 승인 전            |   -    |
| `IN_PROGRESS` | 승인 진행 중                      |   -    |
| `DONE`        | 승인 성공                        |   X    |
| `FAILED`      | 최종 실패 (재시도 한도 초과 또는 비재시도 오류) |   X    |
| `UNKNOWN`     | 응답 불명확, 재시도 예정               |   O    |

### 오류 분류

PG API 오류는 재시도 가능 여부로 분류된다:

- **재시도 불가(Non-Retryable)**: 카드 한도 초과, 비밀번호 오류 등 재시도해도 동일하게 실패할 오류 → 즉시 `FAILED`
- **재시도 가능(Retryable)**: 타임아웃, 서버 오류 등 일시적 장애 → `UNKNOWN` 전환 후 스케줄러 재시도

---

## 복구 플로우

복구 스케줄러가 `UNKNOWN` 상태의 결제를 주기적으로 조회하여 PG API 승인을 재시도한다.

```mermaid
flowchart TD
    START([복구 스케줄러 실행])
    DB[(DB)]
    FETCH["UNKNOWN 상태 결제 조회\n(일정 시간 경과 기준)"]
    CHECK_COUNT{재시도 횟수\n5회 미만?}
    INC_COUNT[재시도 횟수 증가]
    REQUEST[PG API 승인 재시도]
    CHECK_SUCCESS{성공 여부}
    CHECK_RETRY{재시도 가능\n오류 여부}
    DONE[DONE 완료 처리]:::green
    FAILED[FAILED 실패 처리\n+ 보상 트랜잭션 실행]:::red
    UNKNOWN["UNKNOWN 상태 유지\n다음 사이클 대기"]:::yellow
    START --> FETCH
    DB -. " UNKNOWN 상태 조회 " .-> FETCH
    FETCH --> CHECK_COUNT
    CHECK_COUNT -- " No (5회 초과) " --> FAILED
    CHECK_COUNT -- " Yes " --> INC_COUNT
    INC_COUNT --> REQUEST
    REQUEST --> CHECK_SUCCESS
    CHECK_SUCCESS -- " Yes " --> DONE
    CHECK_SUCCESS -- " No " --> CHECK_RETRY
    CHECK_RETRY -- " No (Non-Retryable) " --> FAILED
    CHECK_RETRY -- " Yes (Retryable) " --> UNKNOWN
    UNKNOWN --> DB
    classDef green fill: #D5E8D4, stroke: #82B366, color: #000
    classDef red fill: #F8CECC, stroke: #B85450, color: #000
    classDef yellow fill: #FFF2CC, stroke: #D6B656, color: #000
```

### 재시도 한도(5회) 설정 이유

- 재시도 간격을 고려하면 5회 = 최소 수 분의 복구 시도 기간
- 5회를 넘어도 실패한다면 일시적 장애가 아닌 구조적 문제일 가능성이 높음
- 재시도 횟수가 DB에 기록되므로 이후 운영 모니터링에서 이상 패턴을 추적할 수 있음

---

## 이 모델의 한계

Phase 2 복구 모델은 다음 한계를 가지고 있었으며, Phase 5에서 개선되었다.

| 한계                                   | Phase 5 개선                                      |
|--------------------------------------|-------------------------------------------------|
| `UNKNOWN`이 "알 수 없음"과 "재시도 대기"를 모두 표현 | `RETRYING` 상태로 변경하여 의미 명확히 분리                   |
| 재시도 한도(`RETRYABLE_LIMIT = 5`) 하드코딩   | `RetryPolicy` 도메인 레코드 + `application.yml` 외부 설정 |
| 백오프 없이 고정 폴링 주기로만 재시도                | FIXED/EXPONENTIAL 백오프 전략 도입                     |
| 실패 분류를 예외 타입으로 수행                    | `RecoveryDecision` 값 객체로 복구 결정 집중               |
| PG 상태를 조회하지 않고 무조건 승인 재요청            | `getStatusByOrderId` 선행 조회 패턴                   |
| 한도 소진 후 즉시 FAILED 처리                 | `QUARANTINED` 상태 추가 + 격리 전 최종 확인(FCG)           |

개선된 복구 체계의 전체 상세는 [결제 상태 관리](state-management) 위키를 참고한다.

---

## 관련 위키

- [결제 상태 관리](state-management) — Phase 5 이후 상태 머신, RecoveryDecision, 재고 복구 가드
- [보상 트랜잭션](compensation-tx) — 실패 시 재고 복원 로직
- [트랜잭션 범위 최소화](tx-scope) — TX 분리로 보상 TX가 필요해진 배경

---

## 참고

- 블로그 포스트: [결제 상태 전환 관리와 재시도 로직을 통한 결제 복구 시스템 구축](https://hyoguoo.github.io/blog/payment-status-with-retry)

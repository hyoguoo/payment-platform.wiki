# 상태 기반 복구 모델 및 재시도 로직

> Phase 2 · 결합도 해소 및 자가 복구력

---

## 문제 배경

Toss API 호출이 외부 장애(타임아웃, 네트워크 단절 등)로 실패하면 결제가 중간 상태에서 멈춘다.
재시도 없이 그냥 실패 처리하면 고객의 결제 시도가 영구 유실되고, 재고는 감소된 채 남는다.

반면 무제한 재시도는 PG 장애 시 요청 폭증을 야기하고, 결제 자체가 실제로 실패한 건에 대해서도 계속 시도하는 문제가 있다.

---

## 상태 머신 설계

결제 이벤트의 상태 전환을 명시적으로 정의하여, 어느 상태에서 재시도가 가능한지 코드로 표현한다.

```
READY → IN_PROGRESS → DONE
                    ↘ FAILED
                    ↘ UNKNOWN (재시도 가능 상태)
```

| 상태            | 의미                           | 재시도 가능 |
|---------------|------------------------------|:------:|
| `READY`       | Checkout 완료, 승인 전            |   -    |
| `IN_PROGRESS` | 승인 진행 중                      |   -    |
| `DONE`        | 승인 성공                        |   ✗    |
| `FAILED`      | 최종 실패 (재시도 한계 초과 또는 비재시도 오류) |   ✗    |
| `UNKNOWN`     | 응답 불명확, 재시도 예정               |   ✓    |

Toss API 오류는 두 가지로 분류된다:

- **재시도 불가(Non-Retryable)**: 카드 한도 초과, 비밀번호 오류 등 재시도해도 동일하게 실패할 오류 → 즉시 `FAILED`
- **재시도 가능(Retryable)**: 타임아웃, 서버 오류 등 일시적 장애 → `UNKNOWN` 전환 후 스케줄러 재시도

---

## 복구 플로우

```mermaid
flowchart TD
    START([복구 스케줄러 실행])
    DB[(DB)]
    FETCH[UNKNOWN 상태 결제 조회 (일정 시간 경과 기준)]
    CHECK_COUNT{재시도 횟수 5회 미만 여부}
    INC_COUNT[재시도 횟수 증가]
    REQUEST[Toss API 승인 재시도]
    CHECK_SUCCESS{성공 여부 확인}
    CHECK_RETRY{재시도 가능 오류 여부}
    DONE[DONE 완료 처리]:::green
    FAILED[FAILED 실패 처리 및 보상 트랜잭션 실행]:::red
    UNKNOWN[UNKNOWN 상태 유지 및 다음 사이클 대기]:::yellow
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

---

## 재시도 한계(5회) 설정 이유

- 재시도 간격을 고려하면 5회 = 최소 수 분의 복구 시도 기간
- 5회를 넘어도 실패한다면 일시적 장애가 아닌 구조적 문제일 가능성이 높음
- 재시도 횟수가 DB에 기록되므로 이후 운영 모니터링에서 이상 패턴을 추적할 수 있음

---

## 참고

- 블로그 포스트: [결제 상태 전환 관리와 재시도 로직을 통한 결제 복구 시스템 구축](https://hyoguoo.github.io/blog/payment-status-with-retry)

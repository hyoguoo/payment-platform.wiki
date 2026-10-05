# 서로 다른 주문의 UPDATE 충돌 — MySQL Index Merge 데드락

> 외부 PG 승인 후 결과 저장 단계에서 발생한 Index Merge 데드락을 규명하고, 복합 인덱스 교체로 p99 지연을 해소한 기록

---

## 사전 지식 요약

|          용어           | 짧은 풀이                                                                                               |
|:-----------------------:|:--------------------------------------------------------------------------------------------------------|
|      `Index Merge`      | 두 개 이상의 인덱스 검색 결과를 옵티마이저가 교집합(`Intersection`)하여 대상을 추출하는 실행 계획       |
|   보조 인덱스 락 규칙   | 보조 인덱스 레코드 잠금 시 대응하는 클러스터드 인덱스(`PRIMARY`) 레코드까지 함께 잠그는 InnoDB 메커니즘 |
|    복합 인덱스 교체     | `(status)` 단일 인덱스를 `(status, updated_at)`으로 변경하여 Index Merge 후보에서 원천 배제             |
|     결과 저장 지연      | 외부 PG 승인은 성공했으나 DB 저장 실패로 복구 스케줄러가 회수할 때까지 결제 완료가 지연되는 현상        |
| p99 지연 (Tail Latency) | 데드락으로 인한 60초 복구 대기가 전체 결제 완료 시간 p99 구간으로 전이되는 현상                         |

---

## 문제 배경 — 저장 실패와 복구 대기 지연

[PG 결제 확인 흐름](pg-confirm-flow)은 DB 커넥션 점유 최소화와 인바운드 처리량 유지를 위해 선점, 외부 호출, 결과 저장을 분리한다.

1. **선점 (TX_A)**: Worker가 `pg_inbox`의 `PENDING`을 `IN_PROGRESS`로 갱신하고 트랜잭션을 커밋한다.
2. **외부 PG 호출**: DB 트랜잭션 밖에서 가상 스레드 (Virtual Thread) 기반으로 외부 PG 승인을 요청한다.
3. **결과 저장 (TX_B)**: 새 트랜잭션에서 PG 승인 결과와 Outbox 발행 기록을 원자적으로 저장한다.

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker VT
    participant Vendor as PG 벤더 (외부 API)
    participant DB as MySQL (pg_inbox)
    participant Poll as 복구 워커 (Polling)
    Note over W,DB: 1. 선점 TX (PENDING → IN_PROGRESS 커밋)
    W ->> Vendor: 2. 외부 PG 승인 요청 (트랜잭션 외부 호출)
    Vendor -->> W: 200 OK (승인 완료)

    rect rgba(255, 235, 235, 0.4)
        Note over W,DB: 3. 결과 저장 TX (Index Merge 실행)
        W ->> DB: UPDATE status='APPROVED' WHERE order_id=? AND status='IN_PROGRESS'
        DB -->> W: Deadlock 감지 → TX 자동 롤백
    end

    Note over DB: 외부 승인은 완료됐으나 DB는 IN_PROGRESS 잔존
    Note over DB: 60초 대기 (좀비 임계치 초과 대기)

    rect rgba(220, 240, 200, 0.4)
        Poll ->> DB: IN_PROGRESS 잔존 레코드 회수 (updated_at < now - 60s)
        Poll ->> DB: 승인 결과 재반영 및 확정 커밋
    end
    Note over W,Poll: 결제 완료까지 62~77초 소요 (p99 레이턴시 폭증 원인)
```

### 장애 발생 양상

마지막 결과 저장 트랜잭션 (TX_B)이 데드락으로 롤백되더라도, 앞서 커밋된 `IN_PROGRESS` 상태와 외부 PG사의 승인 결과는 그대로 남는다.

- **DB 상태**: `IN_PROGRESS` 잔존
- **외부 PG 상태**: 승인 완료
- **회수 경로**: 마지막 변경 시각 (`updated_at`) 기준 60초가 지난 뒤 복구 스케줄러 (`PgInboxPollingWorker`)에 의해 회수 대상 진입
- **지연 영향**: 지연 표본 실측 결과 약 63.7초 후 재처리가 시작되어 최종 결제 완료까지 총 62~77초가 소요됨

결과적으로 최종 결제 상태 검사는 통과했으나, 표본 완료 시간과 Worker 실패 로그를 함께 확인하자 데드락으로 인한 60초 복구 대기가 드러났으며, 이로 인해 결제 완료 시간 p99가 73.10초까지 악화되었다.

---

## 데드락 원인 분석 — 서로 다른 주문의 락 경합

현재 승인 결과를 반영하는 SQL은 다음과 같다.

```sql
UPDATE pg_inbox
SET status               = 'APPROVED',
    stored_status_result = :result,
    updated_at           = :now
WHERE order_id = :order_id
  AND status = 'IN_PROGRESS';
```

### 단일 행 지정에도 충돌이 발생하는 이유

`order_id` 컬럼에 UNIQUE 제약조건이 존재함에도, 옵티마이저는 주문 번호 인덱스와 상태 인덱스의 교집합을 구하는 `index_merge`를 실행 계획으로 선택했다.

- **InnoDB UPDATE 락 규칙**: 조건 검색 과정에서 검사하는 모든 인덱스 레코드에 배타 락 (X-Lock)을 요청한다.
- **보조 인덱스 락의 전파**: 보조 인덱스 레코드에 락을 걸 때, 그에 대응하는 클러스터드 인덱스 (`PRIMARY`) 레코드도 함께 잠근다
  ([MySQL 8.0 락 규칙](https://dev.mysql.com/doc/refman/8.0/en/innodb-locks-set.html)).
- **락 범위 확장**: 최종 갱신 대상이 1개 행이라 하더라도, 검색 중 거치는 인덱스 레코드까지 락이 걸리므로 동시 요청 간 충돌 범위가 단일 행으로 한정되지 않는다.

### 재현 덤프 분석

격리 DB
[재현 덤프](https://github.com/hyoguoo/payment-platform/blob/041b753f714c6c89522a477dff01fcc77478e1b9/docs/archive/pg-inbox-index-merge/artifacts/deadlock-1790782129-5-48.txt)
에서 트랜잭션 T1은 주문 A (PK 502596), T2는 주문 B (PK 502601)를 갱신 중이었다.

| 트랜잭션 (수정 대상) |                  보유한 락                  |              획득 대기 중인 락              |
|:--------------------:|:-------------------------------------------:|:-------------------------------------------:|
|   **T1 (주문 A)**    |                A의 `PRIMARY`                | A의 상태 인덱스(`idx_pg_inbox_status`) 항목 |
|   **T2 (주문 B)**    | A의 상태 인덱스(`idx_pg_inbox_status`) 항목 |                A의 `PRIMARY`                |

```mermaid
flowchart LR
    classDef tx fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef lock fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    T1["트랜잭션 1 (T1)<br/>주문 A 수정 시도"]:::tx
    T2["트랜잭션 2 (T2)<br/>주문 B 수정 시도"]:::tx
    L_PK["주문 A의 PRIMARY 락"]:::lock
    L_IDX["주문 A의 상태 인덱스 락"]:::lock
    T1 -->|" 보유 "| L_PK
    L_PK -.->|" 획득 대기 "| T2
    T2 -->|" 보유 (스캔 중 선점) "| L_IDX
    L_IDX -.->|" 획득 대기 "| T1
```

1. T1이 주문 A의 `PRIMARY` 락을 획득한 상태에서 상태 인덱스 락을 추가로 요청한다.
2. T2는 주문 B를 수정하기 위해 상태 인덱스를 스캔하던 중 주문 A의 항목을 거치며 상태 인덱스 락을 선점하고, 대응하는 A의 `PRIMARY` 락을 요청한다.
3. T1과 T2 사이에 상호 락 대기 (Cycle)가 형성되어 InnoDB가 데드락을 감지하고 T1을 롤백했다.

---

## 옵티마이저의 Index Merge 선택 배경

초기 테스트에서는 스키마를 단순화하고 `IN_PROGRESS` 비율을 10%로 설정하여 Index Merge가 재현되지 않았다.
그러나 실제 환경과 동일하게 V1~V7 스키마를 반영하고 완료 이력 50만 건을 적재하자, `IN_PROGRESS` 행이 드문 조건 (<0.002%)에서 병합 실행 계획이 선택되었다.

### 옵티마이저 Trace 비용 분석

옵티마이저 [비용 Trace](https://github.com/hyoguoo/payment-platform/blob/041b753f714c6c89522a477dff01fcc77478e1b9/docs/archive/pg-inbox-index-merge/artifacts/trace-probe-current.json)
분석 결과:

- **전체 데이터 수**: 약 469,899행
- **주문 번호 (`order_id`) 조건 추정**: 1행
- **상태 (`status`) 조건 추정**: 10행
- **공통 행 추정치**: 두 조건이 독립적이라고 가정하여 약 0.000021행으로 계산
- **추가 디스크 읽기 비용 (`disk_sweep_cost`)**: 0 (메모리 내 처리)

|           검색 방식            | 옵티마이저 추정 비용 |      선택 여부       |
|:------------------------------:|:--------------------:|:--------------------:|
|     `index_merge` (교집합)     |       1.23301        | **선택 (최저 비용)** |
| `order_id` 단독 검색 (`range`) |       1.64349        |         제외         |

병합 예상 비용 (1.23301)이 주문 번호 단독 검색 비용 (1.64349)보다 낮게 계산되어 `index_merge`가 선택되었다.

---

## 해결 방안 — 복합 인덱스 교체로 Index Merge 배제

V8 마이그레이션에서 기존 상태 단일 인덱스를 제거하고 상태·시간 복합 인덱스로 교체했다.

```sql
ALTER TABLE pg_inbox
    DROP INDEX idx_pg_inbox_status;
ALTER TABLE pg_inbox
    ADD INDEX idx_pg_inbox_status_updated_at (status, updated_at);
```

### 복합 인덱스 채택 근거

1. **복구 폴링 최적화**: 복구 스케줄러의 `WHERE status = 'IN_PROGRESS' AND updated_at < :before ORDER BY updated_at` 조회를 인덱스로 직접 지원
2. **인덱스 병합 (Index Merge) 후보에서 원천 배제**:
    - 기존 `(status)` 단일 인덱스는 동일 상태 내에서 레코드가 PK 순으로 정렬되어 있어, 옵티마이저가 두 인덱스 검색 결과를 손쉽게 교집합 (Index Merge)할 수 있는 구조였음
    - 반면 `(status, updated_at)` 복합 인덱스는 `updated_at`이 1차 정렬 기준이 되므로 상태만 고정했을 때 PK 정렬 순서가 보장되지 않음
    - 이에 따라 옵티마이저는 정렬 순서가 맞지 않아 병합할 수 없다고 판단
      ([변경 후 Trace](https://github.com/hyoguoo/payment-platform/blob/041b753f714c6c89522a477dff01fcc77478e1b9/docs/archive/pg-inbox-index-merge/artifacts/trace-concurrent-1790782335-100.json)
      에서 `rowid_ordered: false`, 제외 사유 `too_few_roworder_scans` 기록)하여 병합 후보에서 완전히 제외함
    - 결과적으로 옵티마이저는 UNIQUE 주문 번호 인덱스의 `range` 스캔을 단독 실행 계획으로 선택

---

## 설계 결정 요약

| 선택지                                              | 장점                                                           | 단점 및 한계                                         | 채택 여부 |
|:----------------------------------------------------|:---------------------------------------------------------------|:-----------------------------------------------------|:---------:|
| **상태·시간 복합 인덱스 교체**                      | 복구 조회 지원 유지 + 병합 조건 무력화로 Index Merge 원천 배제 | 신규 인덱스 추가 및 마이그레이션 DDL 필요            | **채택**  |
| **쿼리별 인덱스 힌트 (`USE INDEX`)**                | 애플리케이션 레벨에서 즉시 특정 인덱스 강제 가능               | 쿼리 수정 필요, DB 버전/통계 변화에 따른 유연성 저하 |  미채택   |
| **전역 intersection 비활성화 (`optimizer_switch`)** | 인덱스 변경 없이 전역적으로 Index Merge 차단                   | 해당 테이블 외 DB 전체 다른 정상 쿼리 플랜에도 영향  |  미채택   |
| **PK 기준 UPDATE / 기타 복합 인덱스**               | PK 기반 직접 타겟팅으로 락 범위 최소화                         | 애플리케이션 호출 구조 변경 필요, 미검증 대안        |  미채택   |

---

## 변경 전후 성능 측정 및 재현 검증

### 전체 결제 흐름 (E2E 벤치마크)

- **환경**: payment-service 2대, pg-service 2대, 주 부하 40건/초, 외부 PG 응답 지연 100~300ms 모사 (인덱스 변경 전후 각 1회 비교)
- **측정 기준**: 클라이언트의 HTTP 202 수신부터 폴링 조회를 통한 최종 결제 완료 확인 시점까지의 소요 시간 (폴링 간격 대기 포함)

|         지표          | 변경 전  |   변경 후   |   개선 효과    |
|:---------------------:|:--------:|:-----------:|:--------------:|
|  결제 완료 시간 p50   |  509ms   |    510ms    |      유지      |
|  결제 완료 시간 p99   | 73,101ms | **9,281ms** | **87.3% 단축** |
| 승인 결과 저장 데드락 |  163건   |   **0건**   | **완전 해소**  |

인덱스 교체 후 실행에서 결과 저장 데드락이 관측되지 않았으며, 데드락 롤백 후 60초 복구 대기로 인해 발생하던 p99 지연이 대폭 해소되었다
([전체 결제 측정 기록](https://github.com/hyoguoo/payment-platform/blob/041b753f714c6c89522a477dff01fcc77478e1b9/docs/archive/shared-resource-scaleout/SHARED-RESOURCE-SCALEOUT-INVESTIGATION.md)).

### 별도 DB에서의 UPDATE 재현

- **환경**: MySQL 8.0.46, InnoDB, REPEATABLE READ, V1~V7 스키마 + 완료 이력 50만 건
- **방식**: 10개 커넥션에서 서로 다른 주문 500건씩 총 5,000건 동시 처리 (선점 TX → 100~300ms 대기 → 결과 저장 TX 순 진행, 변경 후 비교에 V8 적용)

|             지표             | `(status)` 단일 인덱스 | `(status, updated_at)` 복합 인덱스 |
|:----------------------------:|:----------------------:|:----------------------------------:|
|     결과 UPDATE 첫 시도      |        5,000건         |              5,000건               |
|         첫 시도 성공         |        4,972건         |            **5,000건**             |
|        첫 시도 데드락        |          28건          |              **0건**               |
|   준비·재시도 단계 데드락    |          0건           |                0건                 |
| 기타 오류 / Worker 중도 종료 |          0건           |                0건                 |
|   실행 중 확인된 실행 계획   |     `index_merge`      |       **주문 번호 `range`**        |

---

## 관련 위키

- [PG 결제 확인 흐름](pg-confirm-flow) — 선점, 외부 호출, 결과 저장이 분리된 3단계 비동기 플로우
- [결제 복구 모델](payment-recovery-model) — 지연·실패 결제를 회수하는 복구 스케줄러 및 상태 머신
- [비동기 Outbox & 가상 스레드 기반 결제 플로우](async-outbox) — Outbox 패턴과 비동기 승인 아키텍처
- [동기·비동기 전환 벤치마크](Benchmark-Report) — 동기 vs 비동기 전략의 성능 정량 비교

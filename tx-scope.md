# 트랜잭션 범위 최소화 — DB 커넥션 점유 최적화

> Phase 2 · 결합도 해소 및 자가 복구력

> ⚠️ **Phase 2 시점 — 이후 변경**: 이 문서는 Phase 2에서 트랜잭션 분리의 동기와 결과를 다룬다.  
> Phase 5 (비동기 Outbox) → Phase 6 (MSA + Kafka 양방향) 으로 전면 진화했다.  
> 현재 시스템에서는 HTTP 스레드가 PG API를 직접 호출하지 않으며, payment-service 의 Outbox 가 Kafka 토픽으로 발행 / pg-service 가 외부 PG 호출을 격리 처리한다.  
> Outbox 모델은 [outbox-pattern](outbox-pattern),
> 메시지 전달·소비 멱등은 [message-delivery-and-dedupe](message-delivery-and-dedupe),
> 토폴로지는 [architecture](architecture) 참고.

---

## 문제 배경

초기 구현에서는 결제 확인 플로우 전체가 단일 트랜잭션 안에서 실행됐다.
외부 PG API 호출까지 트랜잭션 경계에 포함되어 있어, 다음 문제가 발생했다.

1. **커넥션 점유 시간 비례 확대**: PG API 응답이 100ms~3,500ms까지 변동하는 동안 DB 커넥션이 아무 작업 없이 점유된 채 대기
2. **HikariCP 풀 고갈**: 동시 요청이 누적되면 커넥션 풀이 빠르게 소진되어 후속 요청이 대기 큐에 적체
3. **연쇄 장애**: 커넥션 풀 고갈이 결제뿐 아니라 checkout, 재고 조회 등 동일 DataSource를 공유하는 모든 DB 연산을 마비시킴

```mermaid
sequenceDiagram
    participant Client
    participant Server
    participant DB
    participant PG as PG API
    Client ->> Server: POST /confirm
    activate Server

    rect rgb(255, 235, 235)
        Note over Server,DB: TX START — 커넥션 점유 시작
        Server ->> DB: 재고 감소 (DB write)
        Server ->> DB: PaymentEvent 상태 변경 (DB write)
        Server ->> PG: POST /confirm (100ms ~ 3,500ms 블로킹)
        PG -->> Server: 응답
        Server ->> DB: 결과 반영 (DB write)
        Note over Server,DB: TX COMMIT — 커넥션 반납
    end

    Server -->> Client: 200 OK
    deactivate Server
```

외부 API 호출 시간 동안 DB 커넥션이 점유된 채 대기한다.
고부하 환경에서 PG API 지연이 누적되면 HikariCP 커넥션 풀이 빠르게 고갈된다.

---

## 해결 접근법 — 트랜잭션 분리

트랜잭션을 두 개로 분리하여 외부 PG API 호출을 트랜잭션 바깥으로 이동했다.

### 변경 전

```
[TX1: 재고 감소 + 상태 변경 + PG API 호출 + 결과 반영]
```

### 변경 후

```mermaid
sequenceDiagram
    participant Client
    participant Server
    participant DB
    participant PG as PG API
    Client ->> Server: POST /confirm

    rect rgb(232, 245, 233)
        Note over Server,DB: TX1 — 짧은 DB 작업만
        Server ->> DB: 재고 감소
        Server ->> DB: PaymentEvent READY → IN_PROGRESS
        Note over Server,DB: TX1 COMMIT — 커넥션 즉시 반납
    end

    Note over Server,PG: 트랜잭션 없음 — 커넥션 미점유
    Server ->> PG: POST /confirm (100ms ~ 3,500ms)
    PG -->> Server: 응답

    rect rgb(232, 245, 233)
        Note over Server,DB: TX2 — 짧은 DB 작업만
        Server ->> DB: 결과 반영
        Note over Server,DB: TX2 COMMIT
    end

    Server -->> Client: 200 OK
```

TX1 커밋 후 커넥션이 즉시 풀로 반납되므로, PG API 대기 시간 동안 다른 요청이 커넥션을 사용할 수 있다.

---

## 커넥션 점유 비교

PG API 평균 응답 시간을 2,750ms로 가정하면:

| 항목         | 분리 전 (단일 TX)            | 분리 후 (TX1 + TX2)            |
|------------|-------------------------|-----------------------------|
| 커넥션 점유 시간  | ~2,790ms (PG API 대기 포함) | ~50ms (TX1 30ms + TX2 20ms) |
| PG 대기 중 점유 | 점유                      | **미점유**                     |
| 점유 시간 변화   | -                       | **98% 감소**                  |

---

## 보상 TX의 필요성

트랜잭션 분리의 대가로, TX1 커밋 이후 PG API 호출이 실패하면 이미 감소된 재고를 되돌릴 수 없는 문제가 발생한다.

```mermaid
flowchart TD
    classDef success fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef danger fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef warning fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef action fill: #EBF5FB,color: #21618C,stroke: #3498DB
    A["TX1 커밋\n재고 감소 완료"]:::success
    A --> B["PG API 호출"]:::action
    B -->|성공| C["TX2: 결과 반영\n정상 종료"]:::success
    B -->|실패| D{"재고 상태"}:::warning
    D --> E["재고는 감소됐지만\n결제는 미완료\n= 유령 재고"]:::danger
    E --> F["보상 TX 필요\n재고 복구 + 상태 FAILED"]:::action
```

| 상황               | 단일 TX               | 분리 TX                     |
|------------------|---------------------|---------------------------|
| PG API 성공        | TX COMMIT — 정상      | TX1 커밋 → TX2 커밋 — 정상      |
| PG API 실패        | TX ROLLBACK — 자동 복구 | TX1 이미 커밋됨 — **보상 TX 필요** |
| 서버 크래시 (PG 호출 전) | TX ROLLBACK — 자동 복구 | TX1 이미 커밋됨 — **복구 필요**    |
| 커넥션 점유           | 전체 시간               | DB 작업 시간만                 |

외부 호출을 트랜잭션 밖으로 분리하는 대가로, 실패 시 TX1을 되돌리는 보상 TX가 필요해진다.
보상 TX의 구체적 설계와 이중 장애 대응은 [보상 TX 실패 대응](compensation-tx) 참고.

---

## 설계 결정 요약

| 결정                        | 이유                                                    |
|---------------------------|-------------------------------------------------------|
| 외부 API 호출을 TX 밖으로 분리      | PG API 대기 중 커넥션 점유를 제거하여 풀 고갈 방지                      |
| TX 경계를 별도 Coordinator에 집중 | 개별 서비스가 TX를 갖지 않으므로 경계 파악이 용이하고, 조합 시 예상치 못한 중첩 TX 방지 |
| 보상 TX로 일관성 보장             | TX 분리의 대가를 수용하되, 재고 복구를 보장하는 안전장치 마련                  |

---

## 결과

![트랜잭션 분리 전후 비교](https://github.com/user-attachments/assets/ff19dac9-a717-4b5d-96e9-de60d199e10a)

---

## 관련 문서

- [보상 TX 실패 대응](compensation-tx) — TX 분리로 필요해진 보상 TX와 이중 장애 대응
- [비동기 Outbox 아키텍처](async-outbox) — Phase 5에서 TX 분리를 기반으로 한 비동기 처리 구조
- [재시도 복구 로직](retry-recovery) — PG API 실패 시 재시도 모델

---

## 참고

- 블로그 포스트: [트랜잭션 범위 최소화를 통한 성능 및 안정성 향상](https://hyoguoo.github.io/blog/minimize-transaction-scope)

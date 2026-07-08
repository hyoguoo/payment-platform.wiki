# 메시지 전달 보장 — at-least-once + 멱등 소비

> Kafka 메시지의 처리 정확도는 두 가지 보장이 결합될 때 성립  
> 발행 측의 최소 한 번 전달 (at-least-once)과 소비 측의 멱등 (idempotent) 소비

본 프로젝트의 세 서비스 dedupe 패턴과 DLQ 처리를 다루며, 발행 측 보장 메커니즘 자체는 [outbox 패턴](outbox-pattern) 위키를 참조한다.

---

## 사전 지식 요약

본 문서에 등장하는 약어와 메서드명을 짧게 정리한다.

|           용어           |                                                                짧은 풀이                                                                 |
|:------------------------:|:----------------------------------------------------------------------------------------------------------------------------------------:|
|           EOS            | Exactly-Once Semantics. Kafka 트랜잭션으로 consumer offset commit 과 producer send 를 한 단위로 묶어 재배달 시에도 중복 발행을 막는 모드 |
|           DLQ            |                            Dead Letter Queue. 처리 한도를 초과하거나 영구 실패한 메시지를 격리하는 별도 토픽                             |
|          broker          |                                                  Kafka 메시지를 저장·전달하는 서버 노드                                                  |
|           ack            |                                          broker 가 producer 에게 메시지 적재 성공을 알리는 응답                                          |
|   idempotent producer    |                 broker 가 같은 producer 의 동일 시퀀스 메시지를 한 번만 적재하도록 producer 측에 시퀀스 번호를 켜는 모드                 |
|        retention         |                                  broker 가 메시지를 보관하는 기간 — 만료되면 컨슈머가 다시 읽을 수 없음                                  |
|        eventUuid         |                                      각 이벤트마다 발행자가 부여하는 고유 식별자 — dedupe 키로 사용                                      |
|            TX            |                     트랜잭션(Transaction). `@Transactional` 은 메서드 단위로 트랜잭션 경계를 잡는 Spring 어노테이션                      |
|        SET NX EX         |                             Redis 명령. NX = 키가 없을 때만 set / EX = TTL 초 단위 / XX = 키가 있을 때만 set                             |
|     transactional.id     |                             producer 인스턴스 식별자 — broker 가 같은 id 의 outdated producer 를 fence 한다                              |
| sendOffsetsToTransaction |                         producer transaction 안에 consumer offset commit 을 추가해 발행과 한 단위로 묶는 메서드                          |
|      read_committed      |                            consumer isolation 모드 — commit 된 트랜잭션 메시지만 노출, abort batch 는 건너뜀                             |
|         markSeen         |                                      pg-service `EventDedupeStore` 의 단일 메서드 — Redis 빠른 필터                                      |
|      INSERT IGNORE       |                  MySQL 구문 — PK 충돌 시 에러 없이 INSERT 를 무시. `ON DUPLICATE KEY UPDATE` 는 충돌 시 UPDATE 로 대체                   |
|     self-loop retry      |             consumer 가 같은 토픽으로 메시지를 재발행해 시간 지연 retry 를 표현하는 패턴 (pg-service 가 attempt 4까지 사용)              |

---

## 세 가지 전달 보장 모델

분산 메시지 시스템의 전달 보장은 세 가지로 나뉜다.

|     모델      |                의미                |                                     비용                                     |
|:-------------:|:----------------------------------:|:----------------------------------------------------------------------------:|
| at-most-once  | 최대 한 번 — 손실 가능, 중복 없음  |                발행 측 retry 제거. 단순하나 메시지 유실 위험                 |
| at-least-once | 최소 한 번 — 손실 없음, 중복 가능  |                   발행 측 retry 활성. 소비자 측 멱등 필수                    |
| exactly-once  | 정확히 한 번 — 손실·중복 모두 없음 | 발행자·broker·소비자 3자 협력 + 트랜잭션 + idempotent producer. 운영 비용 큼 |

본 프로젝트는 at-least-once 전달 방식과 도메인별 멱등 전략을 사용한다.

- 외부 부수효과 (PG 벤더 호출 등) 가 있는 경로는 outbox + RDB inbox 로 at-least-once + 멱등을 묶는다 (pg-service)
- 외부 부수효과 없이 RDB 변경 + Kafka 발행만 있는 경로는 Kafka EOS 로 발행과 소비를 한 트랜잭션 단위에 묶는다 (payment-service)
- 발행 자체가 없는 terminal consumer 는 RDB 단일 멱등으로 충분하다 (product-service)

어느 쪽이든 RDB 멱등이 마지막 방어선으로 남는다.

---

## 발행 측 — at-least-once 보장

발행자가 동일한 메시지를 중복 발송하는 상황은 흔히 발생한다.

```mermaid
flowchart LR
    Outbox[outbox row claim] --> Pub[Kafka producer.send]
    Pub --> Ack{ack 수신}
    Ack -->|성공| Done[outbox DONE 마킹]
    Ack -->|타임아웃| Retry[outbox 재시도]
    Retry --> Pub
    Ack -->|broker 가 받았으나 ack 분실| Retry
```

- broker 가 메시지는 받았으나 producer 가 ack 를 받지 못한 경우
- 같은 producer 인스턴스가 retry 를 보내면 broker 가 PID + 시퀀스 번호로 중복 적재 방지

다만 idempotent producer 가 보장해 주지 못하는 영역이 두 가지 있다.

- 발행 사실 자체 미보장: producer 프로세스가 RDB 커밋 직후 send 직전에 죽거나 send 호출이 누락되는 경우, broker 가 메시지를 본 적이 없어 dedupe 할 대상도 없음
    - [outbox 패턴](outbox-pattern) 으로 RDB 트랜잭션과 발행 의도를 같은 자원에 묶어 해결
- PID 변경 시 중복 적재: producer 인스턴스 재시작으로 PID 가 바뀌면 새 PID 의 시퀀스를 broker 가 이전 PID 와 별도로 다뤄, 같은 메시지가 두 번 적재될 수 있음
    - 소비자 측 멱등성을 모든 컨슈머의 전제 조건으로 두어 방지

---

## 소비 측 멱등 — 세 가지 패턴

세 비즈니스 서비스의 소비자가 사용하는 멱등 메커니즘은 서로 다르다.

| 서비스  |                          어댑터                          |            저장소            |               패턴                |                               후속 작업과의 관계                                |
|:-------:|:--------------------------------------------------------:|:----------------------------:|:---------------------------------:|:-------------------------------------------------------------------------------:|
| payment |          KafkaTransactionManager + JDBC dedupe           |  RDB `payment_event_dedupe`  |    Kafka EOS + RDB 멱등 INSERT    | consumer offset commit + producer send 가 Kafka tx 한 단위 — 발행과 소비를 묶음 |
|   pg    | `EventDedupeStoreRedisAdapter` + `pg_inbox` 본 처리 마킹 | Redis + RDB pg_inbox 2-layer | Redis 빠른 필터 + RDB atomic 필터 |                        RDB layer 가 후속 작업과 같은 TX                         |
| product |                  `JdbcEventDedupeStore`                  |   RDB stock_commit_dedupe    |          RDB 단일 layer           |                         후속 작업(재고 차감)과 같은 TX                          |

각 서비스의 도메인 요구사항에 맞춰 서로 다른 멱등성 패턴을 적용했다.

---

## payment-service — Kafka EOS

payment-service 의 결과 메시지 소비는 RDB 상태 전이와 stock-committed 발행 두 가지를 수행하며, PG 벤더 같은 외부 부수효과가 없다.

- consumer offset commit + producer send 를 Kafka 트랜잭션 한 단위로 묶을 수 있는 조건이라 Kafka EOS 패턴을 채택
- RDB 자원은 같은 tx 에 못 묶이므로 멱등 INSERT 로 회복 책임을 분담

```mermaid
sequenceDiagram
    participant K as Kafka broker
    participant Pay as payment-service
    participant DB as RDB (payment)
    K ->> Pay: events.confirmed (eventUuid)
    Pay ->> Pay: producer.beginTransaction
    Pay ->> DB: BEGIN @Transactional
    Pay ->> DB: PaymentEvent 조회
    alt 종결 상태 (canApplyConfirmResult() == false)
        alt DONE + 메시지 status=APPROVED 재배달
            Pay ->> K: producer.send(stock-committed) — 재고 확정 재발행(브로커 커밋 유실 복구)
        else 그 외 종결(QUARANTINED/FAILED 등)
            Note over Pay,DB: 종결 가드 skip — no-op
        end
    else 비종결 (READY/IN_PROGRESS)
        Pay ->> DB: markIfAbsent payment_event_dedupe(eventUuid)
        alt 신규 (affected=1)
            Pay ->> DB: PaymentEvent 상태 전이
            Pay ->> K: producer.send(stock-committed)
        else 중복 (affected=0)
            Note over Pay,DB: 단순 skip — send 없음<br/>(단일 컨슈머 EOS 서 도달 불가, 방어적 분기)
        end
    end
    Pay ->> DB: COMMIT
    Pay ->> K: sendOffsetsToTransaction(consumer offsets)
    Pay ->> K: producer.commitTransaction
```

|      단계      |                                       동작                                       | 자원  |
|:--------------:|:--------------------------------------------------------------------------------:|:-----:|
|      진입      |    Spring `KafkaTransactionManager` 가 `producer.beginTransaction` 자동 시작     | Kafka |
|   종결 가드    |                   종결(DONE 등)이면 dedupe 단계 진입 없이 분기                   |  RDB  |
|   멱등 마킹    | affected=0 이면 중복(비종결 상태 방어적 분기, 단일 컨슈머 EOS 서 실제 도달 불가) |  RDB  |
|    비즈니스    |                  `PaymentEvent` 상태 전이 (신규 entry 만 수행)                   |  RDB  |
|      발행      |              `producer.send(stock-committed)` — Kafka tx 안 buffer               | Kafka |
|   RDB commit   |                             `@Transactional` commit                              |  RDB  |
| offset commit  |         `sendOffsetsToTransaction(consumer offsets)` — Kafka tx 에 추가          | Kafka |
| 한 단위 commit |            `producer.commitTransaction` — send + offset 한 번에 적용             | Kafka |

---

## pg-service — Redis 빠른 필터 + RDB atomic 필터

pg-service 의 메시지 소비에 대한 작업이 RDB (`pg_inbox` 상태 전이 + `pg_outbox` 발행) 변경이다.

- RDB atomicity 가 본질이므로 dedupe 도 RDB 안에 둠
- 다만 모든 메시지를 RDB 단계까지 보내면 트래픽 부담이 크므로 Redis layer 를 빠른 1차 필터로 존재

```mermaid
sequenceDiagram
    participant K as Kafka
    participant Pg as pg-service listener
    participant R as Redis dedupe
    participant DB as RDB pg_inbox
    participant W as Worker VT
    participant Vendor as PG 벤더
    K ->> Pg: commands.confirm (eventUuid)
    Pg ->> R: markSeen (1시간 TTL)
    alt 1차 차단
        R -->> Pg: false (이미 본 메시지)
        Pg ->> Pg: no-op return
    else 통과
        R -->> Pg: true
        rect rgba(180, 220, 255, 0.18)
            Note over Pg,DB: listener TX — PENDING INSERT
            Pg ->> DB: INSERT pg_inbox status=PENDING
        end
        Pg -->> W: AFTER_COMMIT — 채널 적재
        rect rgba(220, 240, 200, 0.22)
            Note over W,DB: TX_A — 짧게 (CAS 선점)
            W ->> DB: UPDATE status=IN_PROGRESS WHERE status=PENDING
        end
        W ->> Vendor: POST /confirm (TX 밖, 블로킹이지만 VT)
        Vendor -->> W: 응답
        rect rgba(220, 240, 200, 0.22)
            Note over W,DB: TX_B — 결과 반영
            W ->> DB: pg_inbox 종결 전이 + pg_outbox INSERT
        end
    end
```

- Redis layer: TX 외부, 빠른 1차 필터
- RDB layer: 단일 TX 가 아닌 listener PENDING INSERT (TX) → Worker TX_A (CAS 선점) → 벤더 호출 (TX 밖, 블로킹) → TX_B (결과 반영) 로 분리
    - 단일 TX 안에서 벤더를 호출하면 블로킹 동안 DB 커넥션을 점유하므로, 벤더 호출을 TX 밖으로 분리
    - 상세 시퀀스는 [pg-confirm-flow](pg-confirm-flow) 참고

Redis 1차 필터가 통과한 메시지가 RDB 2차에서 다시 막히는 경우가 있는데, 이는 Redis 가 다운됐다가 복구된 직후 같은 메시지가 두 번 들어온 경우 같은 드문 상황이다.

---

## product-service — RDB 단일 layer

product-service 의 재고 확정 메시지 소비는 후속 작업이 RDB 재고 차감이다.

- dedupe 와 후속 작업이 같은 RDB에 존재
- layer 분리할 필요 없이 한 번에 진행

```mermaid
sequenceDiagram
    participant K as Kafka
    participant Prod as product-service
    participant DB as RDB
    K ->> Prod: stock-committed (eventUuid)
    Prod ->> DB: BEGIN
    Prod ->> DB: stock_commit_dedupe INSERT IGNORE eventUuid
    alt 중복
        DB -->> Prod: rowsAffected = 0
        Prod ->> DB: COMMIT (재고 차감 건너뜀)
    else 신규
        DB -->> Prod: rowsAffected = 1
        Prod ->> DB: 재고 차감
        Prod ->> DB: COMMIT
    end
```

`INSERT IGNORE` 또는 `INSERT ... ON DUPLICATE KEY UPDATE` 같은 RDB 의 멱등 INSERT 패턴을 활용한다.

- 같은 트랜잭션 안에서 dedupe 마킹 + 재고 차감 발생
- 둘 중 하나라도 실패하면 트랜잭션이 롤백
- dedupe 테이블의 데이터가 지속적으로 증가 건에 대해선 데이터 정리 스케줄러로 처리

이 모델은 단일 트랜잭션 내에서 모든 작업이 처리되므로 부분 실패 위험이 없다.
---

## 결론 - at-least-once + 멱등 = 도메인 exactly-once

브로커 수준의 exactly-once 보장 없이도, 발행 측의 재시도 로직과 소비 측의 멱등성을 결합해 동일한 수준의 무결성을 확보할 수 있다.

```mermaid
flowchart LR
    Pub[발행자] -->|메시지 1| K1[Kafka]
    Pub -->|중복 메시지 1| K2[Kafka]
    K1 --> Sub[소비자]
    K2 --> Sub
    Sub --> Dedupe{dedupe 검사}
    Dedupe -->|신규| Process[처리]
    Dedupe -->|중복| Skip[no-op]
```

- 같은 메시지가 두 번 도달해도 처리는 한 번만
- 발행 측 retry 가 활성이라 메시지 손실은 없음
- 도메인 멱등 결합으로 비즈니스 관점의 exactly-once 와 동등한 결과 확보

---

## 관련 위키

발행 측 보장 메커니즘은 outbox 패턴 위키를 참조한다.

- [outbox-pattern](outbox-pattern) — 트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶는 발행 보장 메커니즘
- [event-driven-choreography](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스
- [trace-propagation](trace-propagation) — 메시지 흐름을 따라가는 분산 트레이스

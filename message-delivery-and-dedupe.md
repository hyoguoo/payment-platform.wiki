# 메시지 전달 보장 — at-least-once + 멱등 소비

> 🚧 **Phase 6 작업 중 — 일부 미반영**: 본 페이지 일부 결정 / 구현이 아직 코드와 정합 안 맞을 수 있다.

> Kafka 메시지의 처리 정확도는 두 가지 보장이 결합될 때 성립한다.  
> 발행 측은 최소 한 번 전달(at-least-once), 소비 측은 같은 메시지를 두 번 처리하지 않는 멱등 소비.  
> 본 프로젝트의 세 서비스 dedupe 패턴과 DLQ 처리를 다룬다.

---

> Kafka 에 도달한 메시지를 중복 없이 소비하는 방법을 다룬다.  
> 발행 측 보장은 [outbox 패턴](outbox-pattern) 위키를 참조한다.

---

## 사전 지식 요약

본 문서에 등장하는 약어와 메서드명을 짧게 정리한다.

|            용어            |                                       짧은 풀이                                        |
|:------------------------:|:----------------------------------------------------------------------------------:|
|          broker          |                              Kafka 메시지를 저장·전달하는 서버 노드                              |
|           ack            |                       broker 가 producer 에게 메시지 적재 성공을 알리는 응답                       |
|   idempotent producer    |      broker 가 같은 producer 의 동일 시퀀스 메시지를 한 번만 적재하도록 producer 측에 시퀀스 번호를 켜는 모드       |
|        retention         |                    broker 가 메시지를 보관하는 기간 — 만료되면 컨슈머가 다시 읽을 수 없음                    |
|        eventUuid         |                      각 이벤트마다 발행자가 부여하는 고유 식별자 — dedupe 키로 사용                       |
|            TX            |       트랜잭션(Transaction). `@Transactional` 은 메서드 단위로 트랜잭션 경계를 잡는 Spring 어노테이션       |
|        SET NX EX         |          Redis 명령. NX = 키가 없을 때만 set / EX = TTL 초 단위 / XX = 키가 있을 때만 set           |
|     transactional.id     |         producer 인스턴스 식별자 — broker 가 같은 id 의 outdated producer 를 fence 한다          |
| sendOffsetsToTransaction |       producer transaction 안에 consumer offset commit 을 추가해 발행과 한 단위로 묶는 메서드        |
|      read_committed      |          consumer isolation 모드 — commit 된 트랜잭션 메시지만 노출, abort batch 는 건너뜀          |
|         markSeen         |                pg-service `EventDedupeStore` 의 단일 메서드 — Redis 빠른 필터                |
|      INSERT IGNORE       | MySQL 구문 — PK 충돌 시 에러 없이 INSERT 를 무시. `ON DUPLICATE KEY UPDATE` 는 충돌 시 UPDATE 로 대체 |
|     self-loop retry      |  consumer 가 같은 토픽으로 메시지를 재발행해 시간 지연 retry 를 표현하는 패턴 (pg-service 가 attempt 4까지 사용)  |

---

## 세 가지 전달 보장 모델

분산 메시지 시스템의 전달 보장은 세 가지로 나뉜다.

|      모델       |          의미           |                             비용                             |
|:-------------:|:---------------------:|:----------------------------------------------------------:|
| at-most-once  | 최대 한 번 — 손실 가능, 중복 없음 |               발행 측 retry 제거. 단순하나 메시지 유실 위험                |
| at-least-once | 최소 한 번 — 손실 없음, 중복 가능 |                 발행 측 retry 활성. 소비자 측 멱등 필수                 |
| exactly-once  | 정확히 한 번 — 손실·중복 모두 없음 | 발행자·broker·소비자 3자 협력 + 트랜잭션 + idempotent producer. 운영 비용 큼 |

이 프로젝트는 at-least-once 전달 + 도메인별 적정 멱등 전략을 택한다.

- 외부 부수효과(PG 벤더 호출 등) 가 있는 경로는 outbox + RDB inbox 로 at-least-once + 멱등을 묶는다 (pg-service)
- 외부 부수효과 없이 RDB 변경 + Kafka 발행만 있는 경로는 Kafka EOS 로 발행과 소비를 한 트랜잭션 단위에 묶는다 (payment-service)
- 발행 자체가 없는 terminal consumer 는 RDB 단일 멱등으로 충분하다 (product-service)

어느 쪽이든 RDB 멱등이 마지막 방어선으로 남는다.

---

## 발행 측 — at-least-once 보장의 실제

발행자가 같은 메시지를 두 번 이상 보낼 수 있는 시나리오는 흔하다.

```mermaid
flowchart LR
    Outbox[outbox row claim] --> Pub[Kafka producer.send]
    Pub --> Ack{ack 수신}
    Ack -->|성공| Done[outbox DONE 마킹]
    Ack -->|타임아웃| Retry[outbox 재시도]
    Retry --> Pub
    Ack -->|broker 가 받았으나 ack 분실| Retry
```

broker 가 메시지는 받았으나 producer 가 ack 를 받지 못한 경우는 같은 producer 인스턴스가 retry 를 보내면 broker 가 PID + 시퀀스 번호로 중복 적재를 막는다.
Kafka 클라이언트 3.x 의 기본 동작으로 idempotent producer 모드가 켜져 있어, 이 dedupe 와 함께 단일 partition 내 순서 보장도 같이 받는다.

다만 idempotent producer 가 보장해 주지 못하는 영역이 두 가지 있다.

- 발행 사실 자체 — producer 프로세스가 RDB 커밋 직후 send 직전에 죽거나, send 호출이 누락된 경우. broker 가 메시지를 본 적이 없으니 dedupe 할 대상도 없다.
- producer 인스턴스 재시작으로 PID 가 바뀐 경우 — 새 PID 의 시퀀스는 broker 가 이전 PID 의 시퀀스와 별도로 다루므로, 같은 메시지가 두 번 적재될 수 있다.

전자(발행 사실 보장)는 [outbox 패턴](outbox-pattern) 으로 RDB 트랜잭션과 발행 의도를 같은 자원에 묶어 해결한다.
후자(broker 까지 도달한 중복)는 소비자 측 멱등성을 모든 컨슈머의 전제 조건으로 두어 막는다.

---

## 소비 측 멱등 — 세 가지 패턴

세 비즈니스 서비스의 소비자가 사용하는 멱등 메커니즘은 서로 다르다.

|   서비스   |                         어댑터                         |             저장소              |             패턴              |                             후속 작업과의 관계                              |
|:-------:|:---------------------------------------------------:|:----------------------------:|:---------------------------:|:-------------------------------------------------------------------:|
| payment |        KafkaTransactionManager + JDBC dedupe        |  RDB `payment_event_dedupe`  |  Kafka EOS + RDB 멱등 INSERT  | consumer offset commit + producer send 가 Kafka tx 한 단위 — 발행과 소비를 묶음 |
|   pg    | `EventDedupeStoreRedisAdapter` + `pg_inbox` 본 처리 마킹 | Redis + RDB pg_inbox 2-layer | Redis 빠른 필터 + RDB atomic 필터 |                      RDB layer 가 후속 작업과 같은 TX                       |
| product |               `JdbcEventDedupeStore`                |   RDB stock_commit_dedupe    |        RDB 단일 layer         |                         후속 작업(재고 차감)과 같은 TX                         |

세 서비스가 다른 패턴을 쓰는 이유는 도메인 요구가 다르기 때문이다.

---

## payment-service — Kafka EOS

payment-service 의 결과 메시지(`payment.events.confirmed`) 소비는 RDB 상태 전이와 stock-committed 발행이 본질이고, PG 벤더 같은 외부 부수효과가 없다.
consumer offset commit + producer send 를 Kafka 트랜잭션 한 단위로 묶을 수 있는 조건이라 Kafka EOS 패턴을 채택한다.
RDB 자원은 같은 tx 에 못 묶이므로 멱등 INSERT 로 회복 책임을 분담한다.

```mermaid
sequenceDiagram
    participant K as Kafka broker
    participant Pay as payment-service
    participant DB as RDB (payment)
    K ->> Pay: events.confirmed (eventUuid)
    Pay ->> Pay: producer.beginTransaction
    Pay ->> DB: BEGIN @Transactional
    Pay ->> DB: INSERT IGNORE payment_event_dedupe(eventUuid)
    alt 신규
        Pay ->> DB: PaymentEvent 상태 전이
    else 중복 (재배달)
        Note over Pay,DB: 비즈니스 skip — send 는 항상 진행
    end
    Pay ->> K: producer.send(stock-committed)
    Pay ->> DB: COMMIT
    Pay ->> K: sendOffsetsToTransaction(consumer offsets)
    Pay ->> K: producer.commitTransaction
```

|      단계       |                                  동작                                  |  자원   |
|:-------------:|:--------------------------------------------------------------------:|:-----:|
|      진입       | Spring `KafkaTransactionManager` 가 `producer.beginTransaction` 자동 시작 | Kafka |
|   멱등 INSERT   |    `INSERT IGNORE payment_event_dedupe(event_uuid)` — 0 row 면 중복     |  RDB  |
|     비즈니스      |                 `PaymentEvent` 상태 전이 (신규 entry 만 수행)                 |  RDB  |
|      발행       |         `producer.send(stock-committed)` — Kafka tx 안 buffer         | Kafka |
|  RDB commit   |                       `@Transactional` commit                        |  RDB  |
| offset commit |     `sendOffsetsToTransaction(consumer offsets)` — Kafka tx 에 추가     | Kafka |
|  한 단위 commit  |         `producer.commitTransaction` — send + offset 한 번에 적용         | Kafka |

### EOS 보장 범위

> consumer offset commit 과 producer send 가 같은 Kafka 트랜잭션 단위로 commit/abort 된다.

이 보장은 Kafka 안에서만 정확하고, RDB 와 Kafka 사이의 어긋남은 멱등성으로 흡수한다.
RDB commit 은 됐는데 `producer.commitTransaction` 이 실패하면 재시도가 발생한다.
이때 `INSERT IGNORE` 가 0 을 반환해 비즈니스는 skip 하지만 `producer.send` 는 항상 다시 진행하여, 이전 시도가 commit 되지 않았을 가능성을 가정하므로 발행 누락을 막는다.

### 처리 실패와 DLT

비즈니스가 RuntimeException 으로 실패하면 RDB tx rollback + producer abort → consumer offset 미커밋 → broker 재배달.
N회 연속 실패 시 `DefaultErrorHandler` 가 `DeadLetterPublishingRecoverer` 를 호출해 `payment.events.confirmed.dlq` 로 격리한다.
이 토픽은 현재 별도 컨슈머가 없는 수동 처리 토픽으로, 운영자가 격리 사유를 보고 결정한다.(추후 개선 가능)

---

## pg-service — Redis 빠른 필터 + RDB atomic 필터

pg-service 의 명령 메시지(`payment.commands.confirm`) 소비는 후속 작업이 RDB(`pg_inbox` 상태 전이 + `pg_outbox` 발행) 변경이다.
RDB atomicity 가 본질이므로 dedupe 도 RDB 안에 두었다.
다만 모든 메시지를 RDB 단계까지 보내면 트래픽 부담이 크므로 Redis layer 를 빠른 1차 필터로 두었다.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant Pg as pg-service
    participant R as Redis dedupe
    participant DB as RDB pg_inbox
    K ->> Pg: commands.confirm (eventUuid)
    Pg ->> R: markSeen (1시간 TTL)
    alt 1차 차단
        R -->> Pg: false (이미 본 메시지)
        Pg ->> Pg: no-op return
    else 통과
        R -->> Pg: true
        Pg ->> DB: BEGIN
        Pg ->> DB: pg_inbox 상태 조회 / 전이
        DB -->> Pg: NONE -> IN_PROGRESS 전이
        Pg ->> Pg: 벤더 호출
        Pg ->> DB: pg_outbox INSERT
        Pg ->> DB: COMMIT
    end
```

- Redis layer — TX 외부, 빠른 1차 필터
- RDB layer — TX 내부, atomic 한 2차 필터. `pg_inbox` 상태 전이가 후속 작업과 같은 TX 안에 있음

Redis 1차 필터가 통과한 메시지가 RDB 2차에서 다시 막히는 경우가 있는데,
이는 Redis 가 다운됐다가 복구된 직후 같은 메시지가 두 번 들어온 경우 같은 드문 상황이다.
RDB atomic 필터가 마지막 방어선 역할을 한다.

---

## product-service — RDB 단일 layer

product-service 의 재고 확정 메시지(`payment.events.stock-committed`) 소비는 후속 작업이 RDB 재고 차감이다.
dedupe 와 후속 작업이 같은 RDB 에 있으므로 layer 분리할 이유가 없다.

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
같은 트랜잭션 안에서 dedupe 마킹 + 재고 차감이 일어나므로, 둘 중 하나라도 실패하면 트랜잭션이 롤백되어 둘 다 안 일어난 상태로 돌아간다.

이 모델의 장점은 부분 실패 위험이 0이라는 점이다.
단점은 dedupe 테이블이 시간이 갈수록 커진다는 점이 있어 만료 row 정리 스케줄러가 별도로 필요하다.

---

## DLQ — 격리된 메시지 처리

DLQ(Dead Letter Queue)는 처리 한도를 초과하거나 영구 실패한 메시지를 격리하는 보관소다.
이 프로젝트는 두 종류의 DLQ 토픽이 있다.

|             DLQ 토픽             |                       격리 조건                        |                  컨슈머                   |                                 처리                                  |
|:------------------------------:|:--------------------------------------------------:|:--------------------------------------:|:-------------------------------------------------------------------:|
| `payment.commands.confirm.dlq` | pg-service 의 self-loop retry 가 attempt 4 에 도달해도 실패 | pg-service `PaymentConfirmDlqConsumer` | pg_inbox QUARANTINED 전이 + `payment.events.confirmed` QUARANTINED 발행 |
| `payment.events.confirmed.dlq` |    `DefaultErrorHandler` 의 retry 한도 초과 시 자동 격리     |               (없음 — 수동)                |                         운영자가 격리 사유 검토 후 결정                          |

두 DLQ 의 처리 방식이 다른 이유는 격리 메시지의 의미가 다르기 때문이다.

- `commands.confirm.dlq` — "PG 호출이 영구 실패했다" 라는 사실. 자동으로 결제를 격리 상태로 이동시킬 수 있음
- `events.confirmed.dlq` — "결과 처리 자체가 실패했다" 라는 사실. 원인이 다양해(코드 버그 / DB 장애 / Kafka tx 커밋 실패) 자동 처리 위험. 수동 확인

---

## 결론 - at-least-once + 멱등 = 도메인 exactly-once

브로커 차원에서 exactly-once 를 보장하지 않아도, 발행 측 retry + 소비 측 멱등 조합이 같은 효과를 낸다.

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

본 문서는 at-least-once 보장 + 멱등 소비 구현을 다룬다.
발행 측 보장 메커니즘은 outbox 패턴 위키를 참조한다.

- [outbox-pattern](outbox-pattern) — 트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶는 발행 보장 메커니즘
- [event-driven-choreography](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스
- [trace-propagation](trace-propagation) — 메시지 흐름을 따라가는 분산 트레이스

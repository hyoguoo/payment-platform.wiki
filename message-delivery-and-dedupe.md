# 메시지 전달 보장 — at-least-once + 멱등 소비

> Kafka 메시지의 처리 정확도는 두 가지 보장이 결합될 때 성립한다.
> 발행 측은 최소 한 번 전달(at-least-once), 소비 측은 같은 메시지를 두 번 처리하지 않는 멱등 소비.
> 본 프로젝트의 세 서비스 dedupe 패턴과 DLQ 처리를 다룬다.

---

> Kafka 에 도달한 메시지를 중복 없이 소비하는 방법을 다룬다.
> 발행 측 보장은 [outbox 패턴](outbox-pattern) 위키를 참조한다.

---

## 사전 지식 요약

본 문서에 등장하는 약어와 메서드명을 짧게 정리한다.

|                  용어                  |                                       짧은 풀이                                        |
|:------------------------------------:|:----------------------------------------------------------------------------------:|
|                broker                |                              Kafka 메시지를 저장·전달하는 서버 노드                              |
|                 ack                  |                       broker 가 producer 에게 메시지 적재 성공을 알리는 응답                       |
|         idempotent producer          |      broker 가 같은 producer 의 동일 시퀀스 메시지를 한 번만 적재하도록 producer 측에 시퀀스 번호를 켜는 모드       |
|              retention               |                    broker 가 메시지를 보관하는 기간 — 만료되면 컨슈머가 다시 읽을 수 없음                    |
|              eventUuid               |                      각 이벤트마다 발행자가 부여하는 고유 식별자 — dedupe 키로 사용                       |
|                  TX                  |       트랜잭션(Transaction). `@Transactional` 은 메서드 단위로 트랜잭션 경계를 잡는 Spring 어노테이션       |
|              SET NX EX               |          Redis 명령. NX = 키가 없을 때만 set / EX = TTL 초 단위 / XX = 키가 있을 때만 set           |
| markWithLease / extendLease / remove |            payment-service `EventDedupeStore` 의 세 메서드 — 잠금 획득 / 연장 / 해제            |
|               markSeen               |                pg-service `EventDedupeStore` 의 단일 메서드 — Redis 빠른 거름                |
|            INSERT IGNORE             | MySQL 구문 — PK 충돌 시 에러 없이 INSERT 를 무시. `ON DUPLICATE KEY UPDATE` 는 충돌 시 UPDATE 로 대체 |
|           self-loop retry            |  consumer 가 같은 토픽으로 메시지를 재발행해 시간 지연 retry 를 표현하는 패턴 (pg-service 가 attempt 4까지 사용)  |

---

## 세 가지 전달 보장 모델

분산 메시지 시스템의 전달 보장은 세 가지로 나뉜다.

|      모델       |          의미           |                             비용                             |
|:-------------:|:---------------------:|:----------------------------------------------------------:|
| at-most-once  | 최대 한 번 — 손실 가능, 중복 없음 |               발행 측 retry 제거. 단순하나 메시지 유실 위험                |
| at-least-once | 최소 한 번 — 손실 없음, 중복 가능 |                 발행 측 retry 활성. 소비자 측 멱등 필수                 |
| exactly-once  | 정확히 한 번 — 손실·중복 모두 없음 | 발행자·broker·소비자 3자 협력 + 트랜잭션 + idempotent producer. 운영 비용 큼 |

이 프로젝트는 at-least-once + 소비자 측 멱등을 택한다.
브로커가 exactly-once 를 지원하더라도, 결제 도메인 전체 트랜잭션에 그것을 보장하려면 PG 벤더 호출과 RDB 저장을 모두 같은 트랜잭션 단위에 묶어야 한다.
한 자원만 트랜잭션 안에 두는 outbox 패턴과 정합하지 않으므로 at-least-once 가 정합하는 선택이 된다.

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

마지막 갈래 — broker 가 메시지는 받았으나 producer 가 ack 를 받지 못한 경우 — 가 중복의 가장 흔한 원인이다.
producer 가 같은 메시지를 한 번 더 보내면 broker 에는 두 개의 동일 메시지가 적재된다.

이 프로젝트는 producer 측 idempotent 모드를 사용하지 않고 application-level retry 만 운영한다.
대신 소비자 측 멱등성을 모든 컨슈머의 전제 조건으로 둔다.

---

## 소비 측 멱등 — 두 가지 패턴

세 비즈니스 서비스의 소비자가 사용하는 멱등 메커니즘은 서로 다르다.

|   서비스   |                              어댑터                              |             저장소              |             패턴              |                  후속 작업과의 관계                   |
|:-------:|:-------------------------------------------------------------:|:----------------------------:|:---------------------------:|:---------------------------------------------:|
| payment |                `EventDedupeStoreRedisAdapter`                 |     Redis (redis-dedupe)     |       two-phase lease       | 후속 작업이 Redis 와 다른 자원(RDB) → 도메인 가드로 별도 멱등성 회복 |
|   pg    | `EventDedupeStoreRedisAdapter` + `PgInboxRepository.markSeen` | Redis + RDB pg_inbox 2-layer | Redis 빠른 거름 + RDB atomic 거름 |           RDB layer 가 후속 작업과 같은 TX            |
| product |                    `JdbcEventDedupeStore`                     |   RDB stock_commit_dedupe    |        RDB 단일 layer         |              후속 작업(재고 차감)과 같은 TX              |

세 서비스가 다른 패턴을 쓰는 이유는 도메인 요구가 다르기 때문이다.

### 결정 룰 한 줄

> dedupe 와 그 이후 작업이 같은 RDB 자원을 변경하면 RDB, lease/lock 의미가 강하면 Redis.

이 룰의 근거는 두 자원의 트랜잭션 경계다.

- Redis 와 RDB 는 서로 다른 시스템이라 `@Transactional` 이 둘을 같이 묶지 못함
- 부분 실패(Redis 기록 후 RDB 실패) 시 "이미 처리됨" 판정으로 후속 작업이 영구 정지 — 결제 도메인의 정합성 손실 경로
- 따라서 atomicity 가 정확성 요구의 핵심인 곳에서는 dedupe 도 같은 RDB 위에 둔다

---

## payment-service — two-phase lease

payment-service 의 결과 메시지(`payment.events.confirmed`) 소비는 처리 완료까지 시간이 걸릴 수 있고, 처리 도중 다른 인스턴스가 같은 메시지를 받을 수도 있다.
처리 권한의 lease(임대) 의미가 도메인 요구이므로 Redis 를 사용한다.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant Pay as payment-service
    participant R as Redis dedupe
    K ->> Pay: events.confirmed (eventUuid)
    Pay ->> R: SET NX EX 5m (markWithLease)
    R -->> Pay: OK (잠금 획득)
    Pay ->> Pay: processMessage (DB 트랜잭션)
    alt 처리 성공
        Pay ->> R: SET XX EX 8d (extendLease)
        Note over Pay,R: longTtl 까지 dedupe 키 유지
    else 처리 실패
        Pay ->> R: DEL (lease 해제)
        Pay ->> K: events.confirmed.dlq 격리
    end
```

|  단계   |                    동작                     |                 Redis 명령                 |
|:-----:|:-----------------------------------------:|:----------------------------------------:|
|  진입   | `markWithLease(eventUuid, leaseTtl=PT5M)` |  `SET NX EX 300` — 키 없으면 생성, 5분 후 자동 만료  |
| 처리 성공 |   `extendLease(eventUuid, longTtl=P8D)`   | `SET XX EX 691200` — 키 있을 때만 갱신, 8일 후 만료 |
| 처리 실패 |            `remove(eventUuid)`            |        `DEL` — 키 제거. 실패 시 DLQ 발행         |

### TTL 설정의 두 단계 의미

|  TTL  |    이름    |    기본값    |                           의미                            |
|:-----:|:--------:|:---------:|:-------------------------------------------------------:|
| short | leaseTtl | PT5M (5분) |    처리 권한 초기 잠금. processMessage 성공 전까지 다른 consumer 차단    |
| long  | longTtl  | P8D (8일)  | processMessage 성공 후 연장. Kafka retention(7일) + 복구 버퍼(1일) |

leaseTtl 5분이 너무 짧으면 처리가 5분을 넘는 순간 lease 가 풀려 다른 consumer 가 같은 메시지를 다시 잡는다.
너무 길면 워커가 죽었을 때 다음 워커 픽업이 느려질 수 있어, 짧게 설정했다.
processMessage 의 일반 처리 시간(수 초) + 네트워크 여유 + 안전 마진을 고려한 5분이 baseline 이다.

longTtl 은 Kafka retention(7일) 보다 길어야 한다.
retention 끝나기 직전에 broker 가 메시지를 다시 보내면 dedupe 키가 이미 만료되어 중복 처리 위험이 있다.

### 처리 실패와 DLQ

`processMessage` 가 RuntimeException 으로 실패하면 lease 를 제거(`DEL`)한 뒤 DLQ 발행으로 분기한다.
Redis `DEL` 자체가 실패하면(예: Redis 일시 장애) lease 가 자동 만료될 때까지 기다리지 않고 즉시 `payment.events.confirmed.dlq` 에 격리한다.
이 토픽은 현재 별도 컨슈머가 없는 수동 처리 토픽으로, 운영자가 격리 사유를 보고 결정한다.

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
        Prod ->> DB: COMMIT (재고 차감 skip)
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

## DLQ — 격리된 메시지의 운명

DLQ(Dead Letter Queue)는 처리 한도를 초과하거나 영구 실패한 메시지를 격리하는 보관소다.
이 프로젝트는 두 종류의 DLQ 토픽이 있다.

|             DLQ 토픽             |                       격리 조건                        |                  컨슈머                   |                                 처리                                  |
|:------------------------------:|:--------------------------------------------------:|:--------------------------------------:|:-------------------------------------------------------------------:|
| `payment.commands.confirm.dlq` | pg-service 의 self-loop retry 가 attempt 4 에 도달해도 실패 | pg-service `PaymentConfirmDlqConsumer` | pg_inbox QUARANTINED 전이 + `payment.events.confirmed` QUARANTINED 발행 |
| `payment.events.confirmed.dlq` | payment-service 의 결과 처리가 RuntimeException 으로 영구 실패 |               (없음 — 수동)                |                         운영자가 격리 사유 검토 후 결정                          |

두 DLQ 의 처리 방식이 다른 이유는 격리 메시지의 의미가 다르기 때문이다.

- `commands.confirm.dlq` — "PG 호출이 영구 실패했다" 라는 사실. 자동으로 결제를 격리 상태로 이동시킬 수 있음
- `events.confirmed.dlq` — "결과 처리 자체가 실패했다" 라는 사실. 원인이 다양해(코드 버그 / Redis 장애 / DB 장애) 자동 처리 위험. 수동 확인

---

## at-least-once + 멱등 = exactly-once 효과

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
- at-least-once 보장 + 소비자 멱등 결합으로 비즈니스 관점의 exactly-once 와 동등한 결과 확보

이 모델의 비용은 다음 세 가지다.

- 소비자 측 dedupe 저장소 운영 (Redis 또는 RDB 테이블)
- dedupe 키 식별자(eventUuid) 발행 시점에 강제 부여
- 만료 키 정리 — TTL 자동 만료(Redis) 또는 별도 cleanup 스케줄러(RDB)

브로커의 exactly-once 의존을 피하는 대신 위 세 가지 비용을 감수한다.

---

## 관련 위키

본 문서는 at-least-once 보장 + 멱등 소비 구현을 다룬다.
발행 측 보장 메커니즘은 outbox 패턴 위키를 참조한다.

- [outbox-pattern](outbox-pattern) — 트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶는 발행 보장 메커니즘
- [event-driven-choreography](event-driven-choreography) — 토픽 카탈로그와 3자 코레오그래피 시퀀스
- [trace-propagation](trace-propagation) — 메시지 흐름을 따라가는 분산 트레이스

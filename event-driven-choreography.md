# 이벤트 드리븐 코레오그래피

> 🚧 **Phase 6 작업 중 — 일부 미반영**: 본 페이지 일부 결정 / 구현이 아직 코드와 정합 안 맞을 수 있다.

> 결제 확정은 한 서비스가 다른 서비스를 직접 호출하지 않는다.  
> Kafka 토픽 위에 메시지를 발행하면 각 서비스가 자기 책임 영역에서 처리한다.  
> 토픽 카탈로그 / 3자 시퀀스 / 키 전략을 다룬다.

---

## 오케스트레이션과 코레오그래피

분산 시스템에서 여러 서비스를 하나의 비즈니스 트랜잭션으로 묶는 두 가지 패턴이 있다.

|   패턴    |         책임자          |                            특징                             |
|:-------:|:--------------------:|:---------------------------------------------------------:|
| 오케스트레이션 | 중앙 조율자(orchestrator) |            한 컴포넌트가 다른 서비스들을 명령형으로 호출하며 흐름을 지휘             |
| 코레오그래피  |       각 서비스 자체       | 한 서비스가 메시지를 발행하면 그 메시지를 듣는 서비스가 자기 책임을 수행하고 다시 다음 메시지를 발행 |

이 프로젝트는 코레오그래피를 택했다.
한 서비스가 다른 서비스의 내부 절차를 알 필요가 없고, 새 서비스가 흐름에 끼어들 때 발행자 코드를 건드리지 않아도 된다는 점이 강점이다.
대신 흐름의 전체 그림이 코드에 단일 위치로 적혀있지 않으므로 각 서비스의 메시지 책임을 잘 정렬해야 한다.

### 코레오그래피인가 결정 이유

#### 1. 결합 방향의 차이

오케스트레이션은 조율자가 모든 참여 서비스의 API / 상태머신 / 실패 모드를 알고 있다.
코레오그래피는 발행자가 이벤트만 토픽에 던지고, 누가 그것을 어떻게 해석할지는 소비자 책임이다.

|      관계       |         오케스트레이션         |            코레오그래피            |
|:-------------:|:-----------------------:|:----------------------------:|
|     의존 방향     |  orchestrator → 모든 참여자  | 발행자 ⛔ 소비자 (서로 모름, 토픽 계약만 공유) |
|  새 소비자 추가 시   | orchestrator 코드 변경 + 배포 | 새 서비스가 토픽 구독만 하면 됨, 발행자 무변경  |
| payment 의 결정권 |    자기 자리에 있음 (호출 지휘)    | 자기 자리에 있음 (사실 발행 + 결과 사실 소비) |

payment-service 는 "재고(승인) 확정됐다" 를 발행할 뿐, product-service 가 그것으로 RDB 차감을 어떻게 하는지 모른다.
미래에 analytics-service / notification-service 가 같은 토픽을 구독해도 payment-service 는 손대지 않고 처리할 수 있다.

#### 2. 운영 단순성 — 추가 인프라 비용

오케스트레이션 패턴은 안정적인 운영을 위해 다음을 별도로 고려해야한다.

- orchestrator 자체의 상태 storage (워크플로우 인스턴스 영속화)
- 워크플로우 정의 DSL / BPMN / 코드의 배포 lifecycle
- orchestrator HA 클러스터 — leader election / split-brain 방지
- 워크플로우 정의 변경 시 in-flight 인스턴스의 마이그레이션 전략

본 프로젝트는 이미 Kafka 를 메시지 인프라로 두고 있고, 각 서비스가 자기 도메인 outbox 로 발행 보장을 책임진다.
코레오그래피는 추가 운영 단위가 필요하지 않지만, 오케스트레이터를 추가하면 그것을 운영 / 모니터링 / 배포 / 장애 대응할 책임 1단위가 늘어난다.

#### 언제 오케스트레이션이 더 맞는가

본 결정이 코레오그래피가 항상 옳가는 의미가 아니다.
다음 중 하나라도 만족하면 오케스트레이션이 더 적합한 선택이 될 수 있다.

- 워크플로우가 사람의 승인 단계 (manual approval) 포함
- 복잡한 보상 트랜잭션 체이닝 필요
- 워크플로우 변경이 빈번하고 비즈니스 분석가가 직접 정의
- 다수의 마이크로서비스 간 흐름을 비즈니스 차원에서 관리

본 프로젝트는 4 비즈니스 서비스 + 단일 결제 도메인 lifecycle 이라 위 조건 어디에도 해당되지 않는다.

---

## 토픽 카탈로그

운영 중인 토픽은 5개다.
운영 토픽 3개와 DLQ(Dead Letter Queue, 처리에 영구 실패한 메시지를 격리하는 보관소) 2개로 구성된다.

|                토픽                |                      발행자                       |                  소비자                   |                     의미                     |
|:--------------------------------:|:----------------------------------------------:|:--------------------------------------:|:------------------------------------------:|
|    `payment.commands.confirm`    | payment-service (최초) + pg-service (self-retry) |               pg-service               |  결제 확정 명령 — "이 orderId 를 PG 에 confirm 해라"  |
|  `payment.commands.confirm.dlq`  |            pg-service (재시도 한도 초과 시)            | pg-service `PaymentConfirmDlqConsumer` |               명령 처리 영구 실패 격리               |
|    `payment.events.confirmed`    |                   pg-service                   |            payment-service             | PG 결과 회신 — APPROVED / FAILED / QUARANTINED |
|  `payment.events.confirmed.dlq`  |      payment-service (lease remove 실패 시)       |                  (수동)                  |               결과 처리 영구 실패 격리               |
| `payment.events.stock-committed` |         payment-service (APPROVED 시만)          |            product-service             |                  재고 확정 통지                  |

토픽 이름은 각 서비스의 `*Topics.java` 상수 클래스에 독립 선언된다.
공통 모듈을 두지 않고 같은 문자열을 각자 선언하여, 서비스 간 코드 의존을 가지지 않도록 했다.

### `commands` vs `events` 분리 사유

토픽명에 `commands`(명령)와 `events`(이벤트)가 의도적으로 분리되어 있다.

- **commands** — "이걸 해라"라는 의도. 보내는 쪽이 받는 쪽의 행동을 기대함. 한 명의 소비자가 처리한다.
- **events** — "이게 일어났다"라는 사실. 보내는 쪽은 누가 듣는지 모르고 알 필요도 없음. 여러 소비자가 같은 사실을 자기 방식으로 해석한다.

이 분리가 명령형 흐름(payment → pg)과 사실 전파(pg → payment / payment → product)를 토픽명만 보고 구분 가능하게 한다.

---

## 사전 지식 요약

이어지는 시퀀스 다이어그램과 self-loop 설명에 등장하는 도메인 용어를 짧게 정리한다.

|                        용어                         | 짧은 풀이                                                                                                                                                 |
|:-------------------------------------------------:|-------------------------------------------------------------------------------------------------------------------------------------------------------|
|                      outbox                       | 트랜잭션과 함께 RDB 에 메시지를 적어두고 Worker가 발행하는 패턴 — 발행 측 테이블 명명은 서비스별로 `payment_outbox` / `pg_outbox`                                                          |
|                     pg_inbox                      | 수신 메시지를 RDB 에 기록해 중복 소비를 막는 inbox 테이블 (수신 측 대응)                                                                                                       |
|                      dedupe                       | 같은 메시지를 두 번 처리하지 않도록 식별자를 기록·검사하는 동작                                                                                                                  |
|                     Kafka EOS                     | consumer offset commit + producer send 를 한 트랜잭션으로 묶어 발행과 소비의 어긋남을 차단하는 패턴 (`KafkaTransactionManager` + `sendOffsetsToTransaction` + `read_committed`) |
|                    attempt 헤더                     | Kafka 메시지 헤더에 시도 횟수를 실어 retry 카운트를 메시지 자체에 동행시키는 방식                                                                                                   |
|                   Redis 선차감 캐시                    | 결제 진입 시 재고를 Redis 에 먼저 차감하고, 결과에 따라 RDB 누적 차감 또는 캐시 INCR 보상                                                                                           |
|                   at-least-once                   | 최소 한 번 전달 보장 — 중복은 발생할 수 있으나 손실은 없음. 소비자 측 멱등성 필수                                                                                                     |
|                OTel / traceparent                 | OpenTelemetry — 관측성 프레임워크. traceparent 는 W3C Trace Context 표준 헤더로 분산 트레이스 식별자를 메시지에 동행                                                                |
| handleApproved / handleFailed / handleQuarantined | payment-service `PaymentConfirmResultUseCase` 의 결과별 핸들러 메서드                                                                                           |

---

## 결제 확정 코레오그래피 — 3자 시퀀스

### 정상 흐름 (APPROVED)

```mermaid
sequenceDiagram
    participant Browser as 브라우저
    participant Pay as payment-service
    participant K as Kafka
    participant Pg as pg-service
    participant Vendor as PG 벤더
    participant Prod as product-service
    Browser ->> Pay: POST /api/v1/payments/confirm
    Pay ->> Pay: 재고 DECR + outbox PENDING 커밋
    Pay -->> Browser: HTTP 202 Accepted
    Pay ->> K: payment.commands.confirm
    K ->> Pg: PaymentConfirmCommandMessage 수신
    Pg ->> Pg: dedupe + pg_inbox 상태 전이
    Pg ->> Vendor: HTTP confirm
    Vendor -->> Pg: 200 OK (amount, approvedAt)
    Pg ->> K: payment.events.confirmed (APPROVED)
    K ->> Pay: ConfirmedEventMessage 수신
    Pay ->> Pay: Kafka EOS + handleApproved
    Pay ->> K: payment.events.stock-committed
    K ->> Prod: StockCommittedEvent 수신
    Prod ->> Prod: dedupe + RDB 누적 차감
    Browser ->> Pay: GET /status (폴링)
    Pay -->> Browser: DONE
```

핵심 비대칭:

- payment → pg 는 양방향 — 명령을 보내고 결과를 받는다
- payment → product 는 단방향 — 사실(`stock-committed`)만 흘러가고 응답을 기다리지 않는다
- 브라우저는 `/status` 폴링으로 종결 상태를 자기 페이스로 확인한다

### 실패 흐름 (FAILED)

```mermaid
sequenceDiagram
    participant Pay as payment-service
    participant K as Kafka
    participant Pg as pg-service
    participant Vendor as PG 벤더
    Pay ->> K: payment.commands.confirm
    K ->> Pg: 수신
    Pg ->> Vendor: HTTP confirm
    Vendor -->> Pg: 4xx 카드 거절
    Pg ->> K: payment.events.confirmed (FAILED)
    K ->> Pay: 수신
    Pay ->> Pay: handleFailed
    Pay ->> Pay: 재고 캐시 INCR (Redis 보상)
```

FAILED 시 `payment.events.stock-committed` 는 발행되지 않는다.
재고는 Redis 선차감 캐시에서만 차감되어 있으므로 INCR 로 복구하면 끝난다.
product RDB 의 누적 차감은 애초에 일어나지 않았으므로 별도의 복구 메시지가 필요 없다.

### 격리 흐름 (QUARANTINED + DLQ)

```mermaid
sequenceDiagram
    participant Pay as payment-service
    participant K as Kafka
    participant Pg as pg-service
    participant Vendor as PG 벤더
    participant Dlq as DLQ Consumer
    Pay ->> K: payment.commands.confirm
    K ->> Pg: 수신 (attempt=1)
    Pg ->> Vendor: HTTP confirm
    Vendor -->> Pg: 5xx / timeout
    Pg ->> K: payment.commands.confirm 재발행 (attempt=2, available_at=now+backoff)
    Note over Pg: attempt 2,3 동일 패턴 반복
    K ->> Pg: 수신 (attempt=4)
    Pg ->> Vendor: HTTP confirm
    Vendor -->> Pg: 5xx
    Pg ->> K: payment.commands.confirm.dlq
    K ->> Dlq: PaymentConfirmDlqConsumer 수신
    Dlq ->> Pg: pg_inbox QUARANTINED 전이
    Pg ->> K: payment.events.confirmed (QUARANTINED)
    K ->> Pay: 수신
    Pay ->> Pay: handleQuarantined + 재고 보상
```

retry 한도(attempt 4) 초과 시 명령은 DLQ 로 격리된다.
DLQ 소비자는 같은 pg-service 안에 있고, 격리된 명령을 QUARANTINED 사실로 변환해 다시 events 토픽에 흘려보낸다.
payment-service 는 격리 사실을 받아 재고를 보상하고 결제를 격리 상태로 마무리한다.

---

## pg-service self-loop retry

pg-service 가 자기 자신에게 메시지를 다시 보내는 self-loop 패턴은 코레오그래피 안에서 시간 지연 retry 를 표현하는 방식이다.

```mermaid
flowchart LR
    Recv[PaymentConfirmConsumer attempt 헤더 파싱] --> Vendor[벤더 호출]
    Vendor -->|성공| Out1[payment.events.confirmed 발행]
    Vendor -->|retryable 실패| Out2[pg_outbox available_at = now + backoff]
    Out2 --> Self[payment.commands.confirm 재발행 attempt+1]
    Self --> Recv
```

핵심 포인트:

- attempt 헤더가 메시지 따라 같이 흘러간다
- 백오프는 RDB(`pg_outbox.available_at`) 에 기록되어 Worker가 시간을 보고 발행
- attempt 4 에 도달하면 self-loop 대신 DLQ 로 분기

이 모델은 "Kafka producer 의 자체 retry 가 아닌 application-level retry" 를 따른다.
producer 가 재전송하는 것이 아니라, 명시적으로 같은 토픽에 재발행하므로 attempt 카운트 / 백오프 / 한도 정책을 도메인 코드가 통제한다.

---

## 메시지 키 전략

|                토픽                |        파티션 키        |                  의미                  |
|:--------------------------------:|:-------------------:|:------------------------------------:|
|    `payment.commands.confirm`    |       orderId       |     같은 주문의 명령은 같은 파티션 — 처리 순서 보존     |
|    `payment.events.confirmed`    |       orderId       |          같은 주문의 결과는 같은 파티션           |
| `payment.events.stock-committed` |      productId      | 같은 상품의 재고 이벤트는 같은 파티션 — 동시 차감의 순서 보장 |
|  `payment.commands.confirm.dlq`  | orderId (원 메시지와 동일) |        격리된 명령도 주문 단위 추적 키 유지         |
|  `payment.events.confirmed.dlq`  |      eventUuid      |     결과 처리 영구 실패 — 멱등 키 자체가 추적 단위     |

키 선택의 공통 원칙은 Kafka 파티션 내부 순서 보장(per-partition order)을 활용해 도메인 의미가 동일한 메시지를 같은 파티션에 모으는 것이다.

- 주문 단위 순서가 본질인 토픽은 orderId 사용
- 상품 단위 순서가 본질인 stock-committed 는 productId 사용
- 결과 처리 영구 실패는 추적 단위가 멱등 키 자체이므로 events.confirmed.dlq 는 eventUuid 사용

---

## 메시지 순서 보장

분산 메시지 시스템의 순서 보장은 절대적 글로벌 순서가 아니라 어떤 단위로 묶어 순서를 줄 것인가의 문제다.
Kafka는 파티션단위로 보장해주지만, 도메인 가드를 한 층 더 얹는 식으로 개선했다.

### 같은 키 → 같은 파티션 → producer-side 순서 동행

producer 가 같은 키로 두 메시지를 보내면, partitioner 가 같은 파티션으로 라우팅한다.
broker 는 도착 순서대로 offset 을 부여하므로 같은 파티션 내부의 순서는 보존된다.

```mermaid
flowchart LR
    P1["producer\norderId=A msg#1"] --> Part1["partition 0"]
    P2["producer\norderId=A msg#2"] --> Part1
    P3["producer\norderId=B msg#1"] --> Part2["partition 1"]
    Part1 --> C1["consumer thread A\n순서 A1 → A2"]
    Part2 --> C2["consumer thread B\n순서 B1"]
```

#### 본 프로젝트에서 이 보장이 적용되는 단위

| 토픽                               | 키         | 단위                               |
|:---------------------------------|:----------|:---------------------------------|
| `payment.commands.confirm`       | orderId   | 같은 주문의 명령은 항상 producer 발행 순으로 소비 |
| `payment.events.confirmed`       | orderId   | 같은 주문의 결과 회신은 항상 발행 순으로 소비       |
| `payment.events.stock-committed` | productId | 같은 상품의 재고 사실은 항상 발행 순으로 소비       |

### 싱글 스레드 기반 처리 (max.poll.records 내 순서 보존)

Spring Kafka 기본 consumer 카프카 리스너 설정은 하나의 스레드에서만 메시지를 처리하기 때문에, 같은 키를 다른 스레드가 먼저 처리하지 않게 되어 성립한다.

- 추가 concurrency 설정 없이 기본 single thread per partition 을 유지
- 처리량 부족 시 멀티 thread per partition 모델 (Spring Kafka 의 `concurrency` > 파티션 수, 또는 `BatchListener` + 사용자 분배) 을 도입 고려 가능

---

## 토픽 + 책임 전체 매트릭스

```mermaid
flowchart LR
    Browser((브라우저))
    Pay[payment-service]
    Pg[pg-service]
    Prod[product-service]
    Vendor((PG 벤더))
    Browser -->|HTTP confirm| Pay
    Pay -->|payment . commands . confirm 명령| Pg
    Pg -->|payment . commands . confirm self - loop retry| Pg
    Pg -->|payment . commands . confirm . dlq 격리| Pg
    Pg -->|HTTP confirm| Vendor
    Pg -->|payment . events . confirmed 결과 이벤트| Pay
    Pay -->|payment . events . confirmed . dlq 처리 영구 실패| Pay
    Pay -->|payment . events . stock - committed 재고 사실| Prod
```

- payment-service 는 결제 도메인의 시작과 끝을 담당
- pg-service 는 외부 PG 호출 격리와 재시도 정책의 오너
- product-service 는 재고 확정 사실 처리만 담당 — 흐름 제어 책임 없음
- DLQ 는 같은 서비스 내부에서 소비 — 격리는 다른 서비스로 위임하지 않음

---

## 코레오그래피의 비용

코레오그래피는 흐름의 권한을 분산시키는 대신 다음을 새로 만들어야 한다.

|        비용        |                                             이 프로젝트의 대응                                             |
|:----------------:|:--------------------------------------------------------------------------------------------------:|
|   흐름의 단일 시점 부재   |                   각 서비스의 메시지 책임을 토픽 카탈로그로 명시 + 문서로 흐름 작성 (프로젝트 레포지토리 내 docs 관리)                    |
|   메시지 중복 / 손실    |            at-least-once 보장 + 소비자 측 멱등 (Kafka EOS, RDB inbox dedupe, RDB single layer)             |
|      발행 보장       | outbox 패턴 (RDB 안에 발행 의도를 묶음) + Kafka EOS (consumer offset + send 를 Kafka tx 단위로 묶음) — 도메인 적정성으로 선택 |
|    분산 트레이스 단절    |                             OTel + traceparent 가 Kafka 헤더에 자동 주입 / 추출                              |
| retry / 격리 정책 분산 |                각 서비스가 자기 layer 의 실패 모드만 책임 (payment 는 publish 실패 / pg 는 vendor 실패)                 |

---

## 관련 위키

본 문서는 메시지 흐름과 발행·소비 책임을 다룬다.
발행 보장 메커니즘(Outbox 패턴) / 중복 없는 소비(at-least-once + 멱등) / 분산 트레이스는 별도 문서를 참조한다.

- [`outbox-pattern`](outbox-pattern) — payment / pg 두 모델의 상태머신과 발행 보장 Worker
- [`message-delivery-and-dedupe`](message-delivery-and-dedupe) — at-least-once + 도메인별 멱등 소비 + DLQ 처리
- [`trace-propagation`](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파

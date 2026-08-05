# 모놀리스에서 4서비스 MSA로

> 결제 도메인을 단일 모놀리스에서 4개 비즈니스 서비스 + Eureka + Gateway 로 분해한 작업의 결정 사항을 정리한다.  
> 분해 기준 / 토폴로지 / 서비스 간 통신 / 분리 비용을 다룬다.

---

## 배경

이 프로젝트는 단일 모놀리스로 도메인 단위로 패키지는 나뉘어 있었지만, 같은 JVM·같은 DB·같은 배포 단위를 공유했다.

### 결제 도메인의 운영 위험 격리

결제 도메인은 외부 의존도가 높고 통제가 어렵다는 치명적인 위험이 있다.

- PG 벤더 (Toss / NicePay) → 카드사 → 은행 / 간편결제사 chain 은 평균 1~3s, p99 가 5s 를 넘기는 외부 round-trip 발생 가능
- 우리 서비스 배포 주기와 무관하게 API 스펙 변경 발생

모놀리스 안에서는 이 변동성을 격리할 경계가 없어, 외부에서 시작된 문제가 결제 본체를 넘어 다른 도메인까지 전파된다.

|                운영 위험                |                             모놀리스에서의 문제                             |                   분리 후 효과                   |
|:---------------------------------------:|:---------------------------------------------------------------------------:|:------------------------------------------------:|
| PG 벤더 호출의 변동성 (hang / p99 > 5s) |    thread · connection pool 고갈이 product / user 호출 latency 까지 폭증    | vendor 호출 자원 사용이 pg-service 안에서만 제약 |
|            PG 벤더 스펙 변경            |    hot-fix 가 product / user 의 in-progress 작업과 같은 배포 단위에 묶임    |      vendor 변경 시 pg-service만 수정 가능       |
|      도메인별 SLO · 부하 패턴 차이      | alert / metric 이 한 stream — SLO 튜닝 / 인스턴스 수 조정이 도메인끼리 묶임 |        도메인별 SLO · 스케일링 독립 운영         |

### 학습 측면 (부가)

분리는 운영 관점의 결정이지만, 분리 환경에서 발생할 수 있는 주제도 학습을 위해 다룰 수 있게 되었다.

- DB per service + Outbox 패턴
- at-least-once + 멱등 소비
- 분산 트레이싱
- DLQ (Dead Letter Queue, 격리 토픽) + 보상 TX
- service discovery + 클라이언트 사이드 LB

---

## 분리 기준 — Bounded Context

분리는 도메인 경계 (Bounded Context)를 따랐다.

|       모듈        |        역할        |                          분리 사유                          |
|:-----------------:|:------------------:|:-----------------------------------------------------------:|
| `payment-service` |  결제 도메인 본체  |    결제 생명주기 오너, 비동기 confirm 사이클의 상태 SoT     |
|   `pg-service`    | PG 벤더 호출 격리  | 외부 의존이 강한 영역, 격리 시 회복성 정책을 한 곳으로 모음 |
| `product-service` | 상품 + 재고 도메인 |        결제와 다른 라이프사이클(상품 등록/재고 운영)        |
|  `user-service`   |   사용자 도메인    |         결제와 다른 라이프사이클(사용자 등록/조회)          |
|     `gateway`     |  외부 단일 진입점  |          분리된 4서비스 앞단에 라우팅 책임 단일화           |
|  `eureka-server`  | 서비스 디스커버리  |            인스턴스 동적 변동 대응을 위한 인프라            |

각 비즈니스 서비스는 동일한 패키지 구조를 그대로 갖는다.

---

## 토폴로지

```mermaid
flowchart LR
    Browser["브라우저"]

    subgraph Edge
        GW["gateway"]
        E["eureka"]
    end

    subgraph Apps["MSA 4서비스"]
        Pay["payment-service"]
        Pg["pg-service"]
        Prod["product-service"]
        Usr["user-service"]
    end

    subgraph Stores
        MyP[("mysql-payment")]
        MyG[("mysql-pg")]
        MyPr[("mysql-product")]
        MyU[("mysql-user")]
        RedD[("redis-dedupe")]
        RedS[("redis-stock")]
    end

    subgraph Bus
        K[("Kafka")]
    end

    Browser -->|" HTTP /api/v1/payments/* "| GW
    GW --> Pay & Prod & Usr
    Pay & Pg & Prod & Usr -. heartbeat .-> E
    Pay --> MyP
    Pg --> MyG
    Prod --> MyPr
    Usr --> MyU
    Pay --> RedD
    Pg --> RedD
    Prod --> RedD
    Pay --> RedS
    Pay <-->|" payment.commands.confirm /\npayment.events.confirmed "| K
    K <--> Pg
    Pay -->|" payment.events.stock-committed "| K
    K --> Prod
    Pg -->|HTTP| Vendor["Toss / NicePay"]
    Pay -->|HTTP product/user 조회| Prod
    Pay -->|HTTP user 조회| Usr
```

- 외부 진입점은 Gateway 단 하나
- 4서비스 + Gateway 모두 Eureka 에 등록
- 비즈니스 서비스 간 통신은 코드 의존이 아니라 HTTP 또는 Kafka
- 각 비즈니스 서비스는 독립 MySQL 인스턴스를 가짐
- Redis 는 용도별 2 인스턴스 (`redis-dedupe`, `redis-stock`)
- Kafka 는 비동기 양방향 메시징 인프라 (broker 1대, KRaft 모드)

---

## 서비스간 통신 매트릭스

분리 후 서비스 간 통신은 모두 HTTP나 Kafka로 전환했으며, 경계별 통신 방식은 아래와 같다.

|               출발                |                       도착                       |     프로토콜      |                            비고                             |
|:---------------------------------:|:------------------------------------------------:|:-----------------:|:-----------------------------------------------------------:|
|             브라우저              |                     gateway                      |       HTTP        |      `/api/v1/payments/{checkout,confirm,status}/...`       |
|              gateway              | payment-service / product-service / user-service |       HTTP        |                        Eureka 라우팅                        |
|          payment-service          |                 product-service                  | HTTP (Feign + LB) |                 `GET /api/v1/products/{id}`                 |
|          payment-service          |                   user-service                   | HTTP (Feign + LB) |                  `GET /api/v1/users/{id}`                   |
|   payment-service ↔ pg-service    |                      Kafka                       |      양방향       |   `payment.commands.confirm` / `payment.events.confirmed`   |
|      pg-service → pg-service      |                      Kafka                       |     self-loop     | `payment.commands.confirm` 재발행 (자체 retry, attempt < 4) |
|         pg-service → DLQ          |                      Kafka                       |      one-way      |               `payment.commands.confirm.dlq`                |
|         pg-service → 벤더         |                       HTTP                       |      one-way      |              Toss / NicePay confirm/getStatus               |
| payment-service → product-service |                      Kafka                       |      one-way      |              `payment.events.stock-committed`               |
|       payment-service → DLQ       |                      Kafka                       |      one-way      |               `payment.events.confirmed.dlq`                |

- 즉각적인 응답이 필요하고 호출자가 대기해야 한다면 HTTP를 사용
    - 결제 검증을 위한 상품·사용자 조회
- 즉각적인 응답이 필요 없거나 처리 시간이 긴 경우, 혹은 양방향 책임 분리가 필요하다면 Kafka를 사용한다.
    - PG 벤더 호출은 외부 카드망까지 round-trip 이 길어 비동기 Kafka 로 격리
    - 재고 확정 통지는 결제 완료 후 비동기 발행 (`stock-committed`)

---

## DB per Service

4 비즈니스 서비스 모두 독립 MySQL 인스턴스를 가진다.

|    인스턴스     |   소유 서비스   |
|:---------------:|:---------------:|
| `mysql-payment` | payment-service |
|   `mysql-pg`    |   pg-service    |
| `mysql-product` | product-service |
|  `mysql-user`   |  user-service   |

### 분리 동기

- 도메인 경계에서 schema 결합 차단 — cross-service join 자체가 불가능
- 운영 시 백업·복구·스케일을 서비스 단위로 분리

### 분리 비용

- 한 트랜잭션이 두 도메인의 데이터를 같이 수정할 수 없음
- Outbox 패턴 (트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶고, Worker가 발행을 보장하는 패턴) + Kafka 메시지로 구현
- 보고용 join 이 필요한 경우 별도 read model / 데이터 파이프라인 필요 (현 프로젝트 비범위)

---

## Redis 두 인스턴스 분리 운영

Redis는 책임에 따라 두 인스턴스로 나누어 운영한다.

|    인스턴스    |                        책임                        |
|:--------------:|:--------------------------------------------------:|
| `redis-dedupe` | 메시지 dedupe(pg) + checkout 멱등성 store(payment) |
| `redis-stock`  |       재고 선차감 캐시 (Lua 원자 DECR/INCR)        |

### 분리 사유

- 책임 격리: 멱등성 store 와 재고 캐시는 데이터 라이프사이클이 다름
- 장애 도메인 격리: dedupe 가 죽어도 재고 캐시는 살아있음 (반대도 성립)

---

## Kafka — 비동기 메시징 인프라

Kafka 는 KRaft 모드 broker 1대 구성으로, 토픽은 사전 생성한다 (`scripts/smoke/create-topics.sh`).

### 운영 토픽

- `payment.commands.confirm` — 결제 확정 명령
- `payment.commands.confirm.dlq` — pg-service 재시도 한도 초과 격리
- `payment.events.confirmed` — PG 결과 회신
- `payment.events.confirmed.dlq` — payment-service 결과 처리 영구 실패
- `payment.events.stock-committed` — 재고 확정 통지

코레오그래피 기반 상호작용, Outbox 패턴, at-least-once 보장과 멱등 소비 같은 메시징 디테일은 별도 문서에서 다룬다.

---

## 서비스 디스커버리 — Eureka

서비스 디스커버리는 호출자가 코드 변경 없이 인스턴스 위치 (host:port) 변동을 추적하는 인프라다.

- 서비스가 부팅할 때 자기 위치를 디스커버리 서버에 등록
- 호출자는 등록된 인스턴스 목록을 조회해 라우팅

|    항목    |                                     값                                      |
|:----------:|:---------------------------------------------------------------------------:|
|  노드 수   |                      1 (학습용, 실제 운영 시 클러스터)                      |
| 등록 앱 수 | 5 (PAYMENT-SERVICE / PG-SERVICE / PRODUCT-SERVICE / USER-SERVICE / GATEWAY) |
|  등록 키   |                     `spring.application.name` 대문자화                      |

### 의존 흐름

- Gateway 가 라우팅을 위해 Eureka 인스턴스 목록 조회
- payment-service 가 product / user 호출을 위해 Eureka 인스턴스 목록 조회 (클라이언트 사이드 LB)
- pg-service 는 Kafka 로만 통신하므로 Eureka 의존이 라우팅 목적이 아닌 등록 목적에 한정

---

## 외부 진입점 — Gateway

Spring Cloud Gateway (WebFlux 기반)가 단일 진입점으로, gateway 가 Eureka 디스커버리로 경로를 결정한다.

- 외부 노출 포트를 하나로 통일
- 서비스 인스턴스 위치 변경 시 외부 클라이언트가 영향 없음
- 추후 인증 게이트, 레이트 리미트, 헤더 정규화 같은 횡단 정책의 적용 지점

---

## Feign timeout 정책

|      설정      |   값   |                                근거                                |
|:--------------:|:------:|:------------------------------------------------------------------:|
| connectTimeout | 2000ms |     같은 플랫폼 내부 service-to-service 연결은 즉시 수락 가정      |
|  readTimeout   | 5000ms | 내부 service 응답은 평균 100ms 이하, 5s 를 안전 baseline 으로 설정 |

이 값은 외부 PG 벤더 (Toss / NicePay)를 호출하는 pg-service의 HTTP timeout (connect 3s / read 10s)보다 의도적으로 짧게 설정했다.

- 내부 호출 — fail-fast: 같은 클러스터·같은 사양의 service-to-service 호출은 평균 응답이 100ms 이하
    - 5s 는 GC pause·일시적 부하 spike 까지 흡수하고도 남는 buffer 이며, 그 이상 기다리는 것은 호출 스레드를 회복 가망 없는 응답에 묶어두는 자원 낭비
    - 내부 호출은 빠르게 끊고 retry / 상위 회복 정책에 책임을 넘기는 편이 전체 처리량에 유리
- 외부 호출 — 변동 흡수: 카드망 / 은행 / 간편결제사 chain 을 거치는 PG 호출은 평균 1~3s, p99 가 5s 를 넘기는 경우가 잦음
    - 내부 기준 5s 를 그대로 적용하면 정상 응답을 timeout 으로 오판하기 쉬움
    - 로컬 결제 상태와 실제 PG 결과가 어긋나 reconciliation·환불 처리 같은 비용 큰 보정 흐름 생성 리스크 존재
    - 외부 호출은 최대한 기다려 결과를 확정 짓는 편이 전체적인 비용 절감으로 판단

---

## 분리의 비용

시스템을 분리하면 기존의 강결합이 제공하던 안정성을 다른 방식으로 보완해야 한다.

|     끊어진 결합      |                        새로 만든 것                         |
|:--------------------:|:-----------------------------------------------------------:|
|       DB join        |       HTTP / Kafka 메시지로 cross-domain 데이터 조회        |
|    단일 트랜잭션     |   Outbox 패턴(트랜잭션 + 메시지 발행 보장) + Kafka 메시지   |
| 단일 JVM 메시지 전달 |                         Kafka 토픽                          |
|  단일 메모리 dedupe  | Redis(payment) + RDB inbox(pg) + RDB dedupe 테이블(product) |
| 단일 콜스택 트레이스 |                      traceId 기반 추적                      |
|    단일 배포 단위    |       서비스별 독립 배포 가능 + Flyway lifecycle 분리       |

---

## 관련 위키

분리 결과로 도입된 메시징 인프라는 후속 위키를 참조한다.

- [event-driven-choreography](event-driven-choreography): 토픽 카탈로그와 3자 (payment / pg / product) 시퀀스
- [outbox-pattern](outbox-pattern): payment 4상태 머신 / pg processedAt·availableAt 모델과 발행 보장 Worker
- [message-delivery-and-dedupe](message-delivery-and-dedupe): at-least-once + 도메인별 멱등 소비 + DLQ
- [trace-propagation](trace-propagation): OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파

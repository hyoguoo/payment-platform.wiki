# 모놀리스에서 4서비스 MSA로

> 🚧 **Phase 6 작업 중 — 일부 미반영**: 본 페이지 일부 결정 / 구현이 아직 코드와 정합 안 맞을 수 있다.

> 결제 도메인을 단일 모놀리스에서 4개 비즈니스 서비스 + Eureka + Gateway 로 분해한 작업의 결정 사항을 정리한다.  
> 분해 기준 / 토폴로지 / 서비스 간 통신 / 분리 비용을 다룬다.

---

## 배경 — 왜 분리했는가

이 프로젝트는 처음에 단일 모놀리스로 출발했다.
도메인 단위로 패키지(`payment` / `paymentgateway` / `product` / `user`)는 나뉘어 있었지만, 같은 JVM·같은 DB·같은 배포 단위를 공유했다.

모놀리스 구조 자체가 문제는 아니지만, 본 프로젝트가 다루고자 하는 다음 학습 주제 — 부하 시나리오, 장애 주입, 오토스케일링 — 와는 결이 맞지 않는 부분이 있었다.

### 결제 도메인의 운영 위험을 설계로 가두기

결제 도메인의 핵심 위험은 **외부 의존이 가장 크고 통제 불가능하다는 점** 이다.
PG 벤더 (Toss / NicePay) → 카드사 → 은행 / 간편결제사 chain 은 평균 1~3s, p99 가 5s 를 넘기는 외부 round-trip 이고,
API 스펙 변경이 발생이 우리 서비스 배포 주기와 무관하게 발생할 수 있다.
모놀리스 안에서는 이 변동성을 격리할 경계가 없어, 외부에서 시작된 문제가 결제 본체를 넘어 다른 도메인까지 전파된다.

|              운영 위험              | 모놀리스에서의 문제                                                   | 분리 후 효과                             |
|:-------------------------------:|:-------------------------------------------------------------|:------------------------------------|
| PG 벤더 호출의 변동성 (hang / p99 > 5s) | thread · connection pool 고갈이 product / user 호출 latency 까지 폭증 | vendor 호출 자원 사용이 pg-service 안에서만 제약 |
|           PG 벤더 스펙 변경           | hot-fix 가 product / user 의 in-progress 작업과 같은 배포 단위에 묶임      | vendor 변경 시 pg-service만 수정 가능       |
|       도메인별 SLO · 부하 패턴 차이       | alert / metric 이 한 stream — SLO 튜닝 / 인스턴스 수 조정이 도메인끼리 묶임     | 도메인별 SLO · 스케일링 독립 운영               |

### 포트폴리오 관점 + 학습 측면 (부가)

분리는 운영 관점의 결정이지만, 부수적으로 분리 환경에서만 의미 있는 다음 주제들을 직접 다룰 수 있게 됐다.

- DB per service + Outbox 패턴 — 단일 DB · 단일 TX 의 단순함을 잃은 자리에서 발행 보장을 어떻게 만드는가
- at-least-once + 멱등 소비 — 같은 JVM method call 의 exactly-once 를 잃은 뒤 어떻게 복원하는가
- 분산 트레이싱 — stack trace 가 끊기는 환경에서 인과 사슬을 어떻게 잇는가
- DLQ + 보상 트랜잭션 — rollback 으로 끝낼 수 없는 실패를 어떻게 운영 가능한 형태로 다루는가
- service discovery + 클라이언트 사이드 LB — 인스턴스 위치 변동을 호출자가 어떻게 따라가는가

### 최종 분리 이유

결제 도메인의 운영 환경 (외부 의존 다수 / 변경 cadence 비대칭 / 강한 장애 격리 요구) 을 시뮬레이션하기 위해 분리를 택했고, 그 과정에서 아래 학습 주제들을 부수적으로 다룰 수 있게 됐다.

|              조건               |               분리하지 않는 게 정답                |
|:-----------------------------:|:-----------------------------------------:|
|    도메인이 적고 변경 cadence 가 비슷    |             모놀리스 + 패키지 분리로 충분             |
| 소규모 운영 팀 — 한 명이 전체 시스템을 인지 가능 | 분리 후 운영 비용 (배포 / 모니터링 / 트레이싱) 이 분리 이득보다 큼 |
|     트랜잭션 일관성이 도메인 가치의 핵심      |     단일 DB 트랜잭션의 단순성이 분산 보상 트랜잭션 대비 우월     |
|       변동성이 낮고 외부 의존 적음        |               장애 격리의 이득이 적음               |

---

## 분리 기준 — Bounded Context

분리는 도메인 경계(Bounded Context — DDD 에서 한 도메인 모델이 일관된 의미를 갖는 경계)를 따랐다.
인프라 역할(`gateway`, `eureka-server`)은 도메인이 아니므로 분리 대상이 아니라 새로 추가했다.

|        모듈         |                             역할                             |                                분리 사유                                 |
|:-----------------:|:----------------------------------------------------------:|:--------------------------------------------------------------------:|
| `payment-service` |          결제 도메인 본체 — checkout / confirm / status           | 결제 생명주기 오너, 비동기 confirm 사이클의 상태 SoT(Source of Truth, 도메인 데이터의 최종 출처) |
|   `pg-service`    | PG(Payment Gateway, 카드사·간편결제 중개사) 벤더(Toss / NicePay) 호출 격리 |                외부 의존이 가장 강한 영역, 격리 시 회복성 정책을 한 곳으로 모음                |
| `product-service` |                        상품 + 재고 도메인                         |                      결제와 다른 라이프사이클(상품 등록/재고 운영)                      |
|  `user-service`   |                          사용자 도메인                           |                       결제와 다른 라이프사이클(사용자 등록/조회)                       |
|     `gateway`     |                         외부 단일 진입점                          |                       분리된 4서비스 앞단에 라우팅 책임 단일화                        |
|  `eureka-server`  |                         서비스 디스커버리                          |                        인스턴스 동적 변동 대응을 위한 인프라                         |

각 비즈니스 서비스는 동일한 패키지 구조(`domain` / `application` / `presentation` / `infrastructure` / `core` / `exception`)를 그대로 갖는다.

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
    Prod --> RedS
    Pay <-->|" payment.commands.confirm /\npayment.events.confirmed "| K
    K <--> Pg
    Pay -->|" payment.events.stock-committed "| K
    K --> Prod
    Pg -->|HTTP| Vendor["Toss / NicePay"]
    Pay -->|HTTP product/user 조회| Prod
    Pay -->|HTTP user 조회| Usr
```

핵심 사실:

- 외부 진입점은 Gateway 단 하나
- 4서비스 + Gateway 모두 Eureka 에 등록
- 비즈니스 서비스 간 통신은 코드 의존이 아니라 HTTP 또는 Kafka
- 각 비즈니스 서비스는 독립 MySQL 인스턴스를 가짐
- Redis 는 용도별 2 인스턴스(`redis-dedupe`, `redis-stock`)
- Kafka 는 비동기 양방향 메시징 인프라 (broker 1대, KRaft 모드)

---

## 서비스간 통신 매트릭스

분리 후 모든 서비스간 호출은 HTTP 또는 Kafka 로 옮겼으며, 각 경계간 통신은 다음과 같다.

|                출발                 |                        도착                        |       프로토콜        |                           비고                            |
|:---------------------------------:|:------------------------------------------------:|:-----------------:|:-------------------------------------------------------:|
|               브라우저                |                     gateway                      |       HTTP        |    `/api/v1/payments/{checkout,confirm,status}/...`     |
|              gateway              | payment-service / product-service / user-service |       HTTP        |                       Eureka 라우팅                        |
|          payment-service          |                 product-service                  | HTTP (Feign + LB) |               `GET /api/v1/products/{id}`               |
|          payment-service          |                   user-service                   | HTTP (Feign + LB) |                `GET /api/v1/users/{id}`                 |
|   payment-service ↔ pg-service    |                      Kafka                       |        양방향        | `payment.commands.confirm` / `payment.events.confirmed` |
|      pg-service → pg-service      |                      Kafka                       |     self-loop     | `payment.commands.confirm` 재발행 (자체 retry, attempt < 4)  |
|         pg-service → DLQ          |                      Kafka                       |      one-way      |             `payment.commands.confirm.dlq`              |
|          pg-service → 벤더          |                       HTTP                       |      one-way      |            Toss / NicePay confirm/getStatus             |
| payment-service → product-service |                      Kafka                       |      one-way      |            `payment.events.stock-committed`             |
|       payment-service → DLQ       |                      Kafka                       |      one-way      |             `payment.events.confirmed.dlq`              |

### 동기 vs 비동기 결정 룰

- 응답이 즉시 필요하고 호출 측이 응답을 기다려야 하면 HTTP
- 응답이 즉시 필요 없거나, 처리 시간이 길거나, 양방향 책임 분리가 필요하면 Kafka

#### 룰의 결과

- 결제 검증을 위한 상품·사용자 조회는 HTTP (즉시 응답 필요)
- PG 벤더 호출은 외부 카드망까지 round-trip 이 길어 비동기 Kafka 로 격리
- 재고 확정 통지는 결제 완료 후 비동기 발행(`stock-committed`)
- DLQ 도 Kafka 토픽으로 통일해 재처리 정책을 메시지 인프라 위에서 관리

---

## DB per Service

4 비즈니스 서비스 모두 **독립 MySQL 인스턴스**를 가진다.

|      인스턴스       |     소유 서비스      |
|:---------------:|:---------------:|
| `mysql-payment` | payment-service |
|   `mysql-pg`    |   pg-service    |
| `mysql-product` | product-service |
|  `mysql-user`   |  user-service   |

### 분리 동기

- 도메인 경계에서 schema 결합 차단 — cross-service join 자체가 불가능
- 운영 시 백업·복구·스케일을 서비스 단위로 분리
- 코드 의존(`implementation project(':...')`) 0 — 모든 통신은 HTTP 또는 Kafka

### 분리 비용

- 한 트랜잭션이 두 도메인의 데이터를 같이 수정할 수 없음
- **Outbox 패턴**(트랜잭션 커밋과 메시지 발행을 한 RDB 안에서 묶고, Worker가 발행을 보장하는 패턴) + Kafka 메시지로 구현
- 보고용 join 이 필요한 경우 별도 read model / 데이터 파이프라인 필요 (현 프로젝트 비범위)

### Flyway 운영

각 서비스가 자신의 `db/migration/V1__<bounded>_schema.sql` baseline 을 가지고 부팅 시 자동 적용한다.
JPA 는 `ddl-auto: validate` 로 schema ↔ Entity 일치만 검증한다.
서비스마다 마이그레이션 lifecycle 이 독립이라 한 서비스의 schema 변경이 다른 서비스를 멈추지 않는다.

---

## Redis 두 인스턴스 분리 운영

Redis 는 책임이 다른 두 인스턴스로 나뉜다.

|      인스턴스      |                      책임                      |
|:--------------:|:--------------------------------------------:|
| `redis-dedupe` | 메시지 dedupe(pg) + checkout 멱등성 store(payment) |
| `redis-stock`  |         재고 선차감 캐시 (Lua 원자 DECR/INCR)         |

### 분리 사유

- 책임 격리 — 멱등성 store 와 재고 캐시는 데이터 라이프사이클이 다름
- 장애 도메인 격리 — dedupe 가 죽어도 재고 캐시는 살아있음(반대도 성립)
- TTL 정책 분리 — dedupe 는 P8D(8일, ISO-8601 Duration), 재고 캐시는 TTL 미설정 (product RDB 의 미러, 부팅 시 시드)

세부 사용 패턴(도메인별 멱등 소비, Lua 스크립트, CACHE_DOWN 격리)은 별도 문서에서 다룬다.

---

## Kafka — 비동기 메시징 인프라

Kafka 는 KRaft 모드 broker 1대 구성이다.
auto-create 는 비활성, 토픽은 사전 생성한다(`scripts/smoke/create-topics.sh`).

### 운영 토픽

- `payment.commands.confirm` — 결제 확정 명령
- `payment.commands.confirm.dlq` — pg-service 재시도 한도 초과 격리
- `payment.events.confirmed` — PG 결과 회신
- `payment.events.confirmed.dlq` — payment-service 결과 처리 영구 실패
- `payment.events.stock-committed` — 재고 확정 통지

코레오그래피 기반 상호작용, Outbox 패턴, at-least-once 보장과 멱등 소비 같은 메시징 디테일은 별도 문서에서 다룬다.

---

## 서비스 디스커버리 — Eureka

서비스 디스커버리는 인스턴스 위치(host:port) 변동을 호출자가 코드 변경 없이 따라가기 위한 인프라다.
서비스가 부팅할 때 자기 위치를 디스커버리 서버에 등록하고, 호출자는 등록된 인스턴스 목록을 조회해 라우팅한다.

|   항목   |                                      값                                      |
|:------:|:---------------------------------------------------------------------------:|
|  노드 수  |                              1 (학습용, 운영은 클러스터)                              |
| 등록 앱 수 | 5 (PAYMENT-SERVICE / PG-SERVICE / PRODUCT-SERVICE / USER-SERVICE / GATEWAY) |
|  등록 키  |                       `spring.application.name` 대문자화                        |

### 의존 흐름

- Gateway 가 라우팅을 위해 Eureka 인스턴스 목록 조회
- payment-service 가 product / user 호출을 위해 Eureka 인스턴스 목록 조회 (클라이언트 사이드 LB)
- pg-service 는 Kafka 로만 통신하므로 Eureka 의존이 라우팅 목적이 아닌 등록 목적에 한정

---

## 외부 진입점 — Gateway

Spring Cloud Gateway(WebFlux 기반)가 단일 진입점 역할을 한다.
브라우저는 `http://gateway/api/v1/...` 만 호출하고, gateway 가 Eureka 디스커버리로 경로를 결정한다.

라우팅 규칙은 `lb://<service-name>` 형식으로 작성한다.
이 형식이 Eureka 에서 인스턴스 목록을 조회한 뒤 round-robin(여러 인스턴스에 호출을 차례대로 분산하는 알고리즘)으로 분산한다.

분리 동기:

- 외부 노출 포트를 하나로 통일 — 보안·CORS·인증 정책을 한 곳에 적용 가능
- 서비스 인스턴스 위치 변경 시 외부 클라이언트가 영향 없음
- 추후 인증 게이트, 레이트 리미트, 헤더 정규화 같은 횡단 정책의 적용 지점

---

## 클라이언트 사이드 로드밸런싱

호출자가 Eureka 인스턴스 목록을 직접 받아와 분산 결정을 내리는 방식이다.
별도의 LB 서버(서버 사이드 LB)를 두지 않으므로 한 단계 hop 이 줄어드는 대신, 클라이언트 라이브러리(Spring Cloud LoadBalancer / OpenFeign)에 분산 책임이 들어간다.

cross-service HTTP 호출(`payment-service` → `product-service` / `user-service`)은 OpenFeign + Spring Cloud LoadBalancer
조합으로 구성했다.

- `ProductFeignClient` / `UserFeignClient` 인터페이스로 호출을 선언적으로 정의
- base-url 은 service-id 형식(`http://product-service`)으로 작성 — 런타임에 Eureka 인스턴스 목록 resolve + round-robin 분산
- `*FeignConfig.ErrorDecoder` 가 4xx/5xx 응답을 도메인 예외로 매핑해 어댑터 호출 측에서 일관 처리

### 검증 결과

`docker compose up --scale product-service=2` 로 두 인스턴스를 띄우고 결제 흐름을 반복 실행했다.
Prometheus metrics(`http_server_requests_seconds_count{uri="/api/v1/products/{id}"}`) 기준으로 두 인스턴스 호출이 7 / 8 (합 15) 로
분산되어 round-robin 이 정상 동작함을 확인했다.

### Feign timeout 정책

|       설정       |   값    |                         근거                         |
|:--------------:|:------:|:--------------------------------------------------:|
| connectTimeout | 2000ms |     같은 플랫폼 내부 service-to-service 연결은 즉시 수락 가정      |
|  readTimeout   | 5000ms | 내부 service 응답은 평균 100ms 이하, 5s 를 안전 baseline 으로 설정 |

이 값은 외부 PG 벤더(Toss / NicePay)를 호출하는 pg-service 의 HTTP timeout(connect 3s / read 10s)보다 의도적으로 짧게 잡혀 있다.
내부와 외부 호출은 latency 분포와 실패 시 비용 구조가 다르므로, 같은 timeout 으로 덮을 수 없다.

- **내부 호출 — fail-fast**: 같은 클러스터·같은 사양의 service-to-service 호출은 평균 응답이 100ms 이하
    - 5s 는 GC pause·일시적 부하 spike 까지 흡수하고도 남는 buffer 이며, 그 이상 기다리는 것은 호출 스레드를 회복 가망 없는 응답에 묶어두는 자원 낭비
    - 내부 호출은 빠르게 끊고 retry / 상위 회복 정책에 책임을 넘기는 편이 전체 처리량에 유리
- **외부 호출 — 변동 흡수**: 카드망 / 은행 / 간편결제사 chain 을 거치는 PG 호출은 평균 1~3s, p99 가 5s 를 넘기는 경우가 잦음
    - 내부 기준 5s 를 그대로 적용하면 정상 응답을 timeout 으로 오판하기 쉬움
    - 로컬 결제 상태와 실제 PG 결과가 어긋나 reconciliation·환불 처리 같은 비용 큰 보정 흐름 생성 리스크 존재
    - 외부 호출은 최대한 기다려 결과를 확정 짓는 편이 전체적인 비용 절감으로 판단

### 후속 예정

- 회복성 정책(Resilience4j CircuitBreaker, fallback) 도입 예정 — Phase 4(Toxiproxy 장애 주입 + k6 부하 시나리오 + 로컬 오토스케일러) 작업과 함께 진행

---

## 분리의 비용

결합을 끊으면 그 결합이 제공하던 보장을 다른 메커니즘으로 대체해야 한다.

|    끊어진 결합     |                                  새로 만든 것                                  |
|:-------------:|:-------------------------------------------------------------------------:|
|    DB join    |                   HTTP / Kafka 메시지로 cross-domain 데이터 조회                   |
|    단일 트랜잭션    |                  Outbox 패턴(트랜잭션 + 메시지 발행 보장) + Kafka 메시지                  |
| 단일 JVM 메시지 전달 |                       Kafka 토픽 카탈로그 (운영 3 + DLQ 2)                        |
| 단일 메모리 dedupe | Redis(payment) + RDB inbox(pg) + RDB dedupe 테이블(product) — 도메인별 적절 저장소 선택 |
|  단일 콜스택 트레이스  |                               traceId 기반 추적                               |
|   단일 배포 단위    |                    서비스별 독립 배포 가능 + Flyway lifecycle 분리                    |

### 후속 위키로 위임된 보강 자산

새로 만든 자산 중 다음은 본 문서 범위를 넘어 후속 위키에서 자세히 다룬다.

- Outbox 상세 (payment / pg 두 모델의 상태머신과 Worker)
    - → [outbox-pattern](outbox-pattern)
- Dedupe 저장소 결정 룰 (왜 세 서비스가 다른 저장소를 쓰는가)
    - → [message-delivery-and-dedupe](message-delivery-and-dedupe) "소비 측 멱등" 섹션
- payment-service Kafka EOS 멱등 소비 (KafkaTransactionManager + RDB 멱등 INSERT + sendOffsetsToTransaction)
    - → [message-delivery-and-dedupe](message-delivery-and-dedupe) "payment-service — Kafka EOS" 섹션

---

## 관련 위키

분리 결과로 도입된 메시징 인프라는 후속 위키를 참조한다.

- [event-driven-choreography](event-driven-choreography) — 토픽 카탈로그와 3자(payment / pg / product) 시퀀스
- [outbox-pattern](outbox-pattern) — payment / pg 두 모델의 상태머신과 발행 보장 Worker
- [message-delivery-and-dedupe](message-delivery-and-dedupe) — at-least-once + 도메인별 멱등 소비 + DLQ
- [trace-propagation](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파

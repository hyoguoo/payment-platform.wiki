# 결제 이력 추적 및 핵심 지표 모니터링

> Phase 3 · 운영 가시성 및 안정성

> ⚠️ **Phase 3 시점 — 이후 변화**: Micrometer + Prometheus 패턴은 유지되며,  
> MSA 분리 후 패키지가 모놀리스 `core.common.metrics` → 서비스별 `core/metrics` 로 분산됐다.  
> 추가로 분산 트레이스 (Tempo) + 로그 (Loki) 통합으로 확장됐다. 현재 시스템은 [architecture](architecture) 참고.

---

## 문제 배경

결제 플로우가 복잡해질수록 다음 두 가지가 필요해진다:

1. **이력 추적**: 특정 결제 건의 상태 변화를 시간 순으로 재현할 수 있어야 함
2. **지표 모니터링**: 승인 지연 급증, 에러율 상승 등 이상 징후를 실시간으로 감지해야 함

이 없으면 문제가 터졌을 때 원인 파악이 사후에만 가능하고, 고객 문의에 정확한 답변이 어렵다.

---

## 결제 이력 (PaymentHistory)

결제 이벤트의 상태 변경이 발생할 때마다 `PaymentHistory` 레코드를 남긴다.
현재 상태만 저장하는 것과 달리, 언제 어떤 이유로 상태가 바뀌었는지 전체 이력을 보존한다.

### 엔티티 구조

`PaymentHistory` 도메인 객체는 다음 필드로 구성된다.

| 필드               | 타입                   | 설명                       |
|------------------|----------------------|--------------------------|
| `id`             | `Long`               | PK (auto-increment)      |
| `paymentEventId` | `Long`               | 대상 `PaymentEvent`의 FK    |
| `orderId`        | `String`             | 주문 식별자 (검색/필터용)          |
| `previousStatus` | `PaymentEventStatus` | 변경 전 상태 (생성 시 `null`)    |
| `currentStatus`  | `PaymentEventStatus` | 변경 후 상태                  |
| `reason`         | `String`             | 변경 사유 (TEXT, PG 응답 코드 등) |
| `changeStatusAt` | `LocalDateTime`      | 상태 변경 시각                 |

JPA 엔티티(`PaymentHistoryEntity`)는 `BaseEntity`를 상속하여 `createdAt`, `updatedAt`이 자동 관리된다.

### 이벤트 기반 기록 파이프라인

이력 기록은 Spring의 `ApplicationEventPublisher`와 `@TransactionalEventListener`를 결합하여, 도메인 계층과 이력 저장 계층의 결합도를 낮춘다.

```mermaid
flowchart LR
    classDef domain fill: #EBF5FB,color: #21618C,stroke: #3498DB
    classDef event fill: #FEF9E7,color: #7D6608,stroke: #F1C40F
    classDef listener fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef infra fill: #F5F5F5,color: #616161,stroke: #9E9E9E
    A["PaymentTransactionCoordinator\n상태 전환 수행"]:::domain
    B["PaymentEventPublisher\n상태 변경 이벤트 발행"]:::domain
    C["ApplicationEventPublisher\nSpring 이벤트 디스패치"]:::event
    D["PaymentHistoryEventListener\n@TransactionalEventListener\nBEFORE_COMMIT"]:::listener
    E["PaymentHistoryServiceImpl\n이력 기록 위임"]:::listener
    F["PaymentHistoryUseCase\n이력 저장"]:::listener
    G["PaymentHistoryRepository\nJPA INSERT"]:::infra
    A --> B --> C --> D --> E --> F --> G
```

---

## 커스텀 메트릭

Micrometer를 통해 결제 도메인에 특화된 지표를 수집한다. 모든 메트릭 클래스는 `core.common.metrics` 패키지에 위치한다.

### 메트릭 목록

| 메트릭 이름                                   | Micrometer 타입 | 클래스                        | 태그                                    |
|------------------------------------------|---------------|----------------------------|---------------------------------------|
| `payment_state_current_total`            | Gauge         | `PaymentStateMetrics`      | `status`                              |
| `payment_transition_total`               | Counter       | `PaymentTransitionMetrics` | `from_status`, `to_status`, `trigger` |
| `payment_transition_duration_seconds`    | Timer         | `PaymentTransitionMetrics` | `from_status`, `to_status`            |
| `payment_health_stuck_in_progress_total` | Gauge         | `PaymentHealthMetrics`     | -                                     |
| `payment_health_max_retry_reached_total` | Gauge         | `PaymentHealthMetrics`     | -                                     |
| `payment_quarantined_total`              | Counter       | `PaymentQuarantineMetrics` | `reason`                              |
| `toss.api.call.total`                    | Counter       | `TossApiMetrics`           | `operation`, `status`, `error_type`   |
| `toss.api.call.duration`                 | Timer         | `TossApiMetrics`           | `operation`, `status` (p50/p95/p99)   |

### PaymentStateMetrics — 상태별 실시간 건수

`PaymentStateMetrics`는 `@Scheduled`로 주기적(기본 10초)으로 DB를 폴링하여 `PaymentEventStatus`별 건수를 Gauge로 갱신한다.
`@PostConstruct`에서 모든 상태에 대해 Gauge를 사전 등록하고, `ConcurrentHashMap<PaymentEventStatus, AtomicLong>`으로 값을 관리한다.

폴링 쿼리는 `status` 컬럼의 인덱스를 활용한 `COUNT ... GROUP BY status` 단일 쿼리로 실행되며, 10초 주기의 경량 집계이므로 일반적인 트래픽 수준에서 DB 부하는 문제가 없다 판단했다.
대규모 트래픽 환경에서는 읽기 전용 레플리카로 폴링 대상을 분리하거나, 폴링 주기를 조정하여 부하를 제어할 수 있다.

### PaymentTransitionMetrics — 상태 전환 추적

`PaymentTransitionMetrics`는 상태 전환이 발생할 때마다 Counter를 증가시키고, 전환 소요 시간을 Timer로 기록한다.
`@PaymentStatusChange` AOP 어노테이션과`PaymentStatusMetricsAspect`를 통해 자동 수집된다.

`PaymentStatusMetricsAspect`는 `@Around` 어드바이스로 다음을 수행한다:

1. 메서드 실행 전 `PaymentEvent`에서 `fromStatus`와 `lastStatusChangedAt` 추출
2. 메서드 실행 후 결과에서 `toStatus` 추출
3. `trigger`가 `"auto"`면 콜 스택에서 `PaymentConfirmService`/`PaymentRecoverService`/`PaymentExpirationService` 중 트리거 유형 자동 감지
4. `Duration`을 계산하여 전환 메트릭 기록 호출

### PaymentHealthMetrics — 이상 징후 감지

`PaymentHealthMetrics`는 두 가지 건강 지표를 폴링(기본 10초)으로 수집한다.

- `stuck_in_progress`: `IN_PROGRESS` 상태가 설정 시간(기본 5분) 이상 지속된 건수
- `max_retry_reached`: 재시도 횟수가 설정 한도(기본 5회) 이상인 건수

임계값은 `application.yml`의 `metrics.payment.health.thresholds.*` 프로퍼티로 외부 주입된다.

### PaymentQuarantineMetrics — 격리 건 추적

`PaymentQuarantineMetrics`는 `QUARANTINED` 상태로 전환될 때마다 `reason` 태그와 함께 Counter를 증가시킨다. 격리 사유별 빈도를 파악하여 시스템 이상 패턴을 식별한다.

### TossApiMetrics — PG API 성능 추적

`TossApiMetrics`는 PG API 호출의 성공/실패 횟수(Counter)와 레이턴시 분포(Timer, p50/p95/p99 퍼센타일)를 수집한다.
`@TossApiMetric` 어노테이션과`TossApiMetricsAspect`를 통해 AOP 기반으로 자동 수집된다.

`@TossApiMetric` 어노테이션은 `Type` enum으로 `SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`를 구분하며,
`@ErrorCode` 파라미터 어노테이션으로 에러 코드를 태그에 포함시킨다.

### 비동기 플로우의 관측 맹점

HTTP 2xx 응답률만으로는 비동기 결제 플로우의 실제 성공 여부를 판단할 수 없다. 아래 다이어그램은 HTTP 응답과 실제 결제 결과가 분리되는 구간을 보여준다.

```mermaid
flowchart TD
    classDef http fill: #D5F5E3,color: #0E6251,stroke: #28B463
    classDef blind fill: #FADBD8,color: #7B241C,stroke: #E74C3C
    classDef metric fill: #EBF5FB,color: #21618C,stroke: #3498DB
    A["클라이언트 confirm 요청"] --> B["API 서버\n202 Accepted 응답"]:::http
    B --> C["HTTP 모니터링\n2xx 성공으로 집계"]:::http
    B --> D["비동기 Outbox 처리 시작"]
    D --> E{"PG 승인 결과"}
    E -->|" 성공 "| F["PaymentEvent → DONE"]:::http
    E -->|" 실패 "| G["PaymentEvent → FAILED"]:::blind
    E -->|" 타임아웃 "| H["PaymentEvent → RETRYING"]:::blind
    G --> I["HTTP 모니터링에서는\n감지 불가능 (맹점)"]:::blind
    H --> I
    F --> J["payment_state_current_total\npayment_transition_total\n으로 독립 감지"]:::metric
    G --> J
    H --> J
```

`payment_state_current_total`에서 `FAILED` 건수가 급증하거나,
`payment_health_stuck_in_progress_total`이 0이 아닌 값을 유지하면 HTTP 지표와 무관하게 이상을 감지할 수 있다.

---

## 어드민 페이지

운영팀이 코드 없이 결제 이벤트 현황을 조회할 수 있는 어드민 페이지를 구현했다. `PaymentAdminController`는 Thymeleaf 기반 서버사이드 렌더링으로 동작한다.

### API 엔드포인트

| 경로                                 | 메서드   | 설명                        | 파라미터                      |
|------------------------------------|-------|---------------------------|---------------------------|
| `/admin/payments/events`           | `GET` | 결제 이벤트 목록 (페이징, 주문 ID 검색) | `page`, `size`, `orderId` |
| `/admin/payments/events/{eventId}` | `GET` | 이벤트 상세 (주문 정보 + 상태 전환 이력) | `eventId` (path)          |
| `/admin/payments/history`          | `GET` | 이력 목록 (페이징, 주문 ID 검색)     | `page`, `size`, `orderId` |

이벤트 상세 페이지에서는 결제 정보, 주문 상세, 상태 전환 타임라인를 함께 조회하여 한 화면에서 결제 건의 전체 생명주기를 확인할 수 있다.

![Grafana 대시보드](https://github.com/user-attachments/assets/0bf123ea-0b32-4a89-8368-34734e40c8b6)

![어드민 페이지](https://github.com/user-attachments/assets/92aee152-fa7a-4570-b1d7-ad3191e9a121)


---

## 운영 연동 — Prometheus + Grafana

### 인프라 구성

`docker-compose.yml`에서 Prometheus, Grafana, cAdvisor를 포함한 모니터링 스택을 구성한다.

| 서비스        | 포트     | 역할                                            |
|------------|--------|-----------------------------------------------|
| Prometheus | `9090` | 메트릭 수집 및 저장 (TSDB)                            |
| Grafana    | `3000` | 대시보드 시각화 (admin / admin123!)                  |
| cAdvisor   | `8090` | 컨테이너 CPU/메모리 리소스 메트릭                          |
| App        | `8080` | Spring Boot Actuator (`/actuator/prometheus`) |

### 수집 경로

Prometheus는 `prometheus.yml` 설정에 따라 Spring Boot 앱의 Actuator 엔드포인트를 10초 주기로 스크랩한다.

```yaml
# prometheus.yml (발췌)
scrape_configs:
  - job_name: 'payment-platform'
    metrics_path: '/actuator/prometheus'
    scrape_interval: 10s
    static_configs:
      - targets: [ 'app:8080' ]
```

Grafana는 Prometheus를 기본 데이터소스(`provisioning/datasources/prometheus.yml`)로 사전 등록하여, 컨테이너 기동 시 별도 설정 없이 대시보드를 즉시 사용할 수 있다.

---

## 설계 결정 요약

| 결정                                           | 이유                                                                   |
|----------------------------------------------|----------------------------------------------------------------------|
| `@TransactionalEventListener(BEFORE_COMMIT)` | 이력과 상태 전환을 동일 트랜잭션에서 원자적으로 저장, 커밋 후 이벤트 방식은 이력 누락 위험                 |
| `@Order(HIGHEST_PRECEDENCE)` 이력 리스너          | 다른 리스너보다 먼저 실행되어 이력 저장 실패 시 전체 트랜잭션 롤백                               |
| Gauge 폴링(10초) 방식의 상태 카운터                     | Counter 증감 방식은 재시작 시 값 유실, DB 폴링으로 항상 정확한 스냅샷 보장                     |
| AOP 기반 메트릭 수집 (`@PaymentStatusChange`)       | 비즈니스 로직에 메트릭 코드를 삽입하지 않고 관심사 분리                                      |
| 콜 스택 기반 trigger 자동 감지                        | 어노테이션 파라미터만으로는 호출 컨텍스트(confirm/recovery/expiration)를 구분할 수 없어 런타임 추론 |
| Timer에 p50/p95/p99 퍼센타일 발행                   | 평균 레이턴시만으로는 꼬리 지연(tail latency) 식별 불가                                |
| 격리 건 별도 Counter 분리                           | FAILED 내에서 격리 사유를 구분하여 자동 복구 이탈 패턴 추적 가능                             |
| Grafana 데이터소스 프로비저닝 자동화                      | 수동 설정 없이 `docker compose up`만으로 전체 모니터링 스택 즉시 가동                     |

---

## 관련 위키

- [결제 상태 관리](state-management) — `PaymentEvent` 상태 머신, 복구 사이클 전체 플로우
- [구조화된 로깅](structured-logging) — LogFmt 기반 로깅 체계, ELK 연동

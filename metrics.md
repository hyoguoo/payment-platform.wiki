# 결제 이력 추적 및 핵심 지표 모니터링

> Phase 3 · 운영 가시성 및 안정성

> ⚠️ Phase 3 시점 — 이후 변화: Micrometer + Prometheus 패턴은 유지  
> MSA 분리 후 패키지가 모놀리스 `core.common.metrics` → 서비스별 `core/metrics` 로 분산  
> 추가로 분산 트레이스 (Tempo) + 로그 (Loki) 통합으로 확장  
> 현재 시스템은 [architecture](architecture) 참고
---

## 문제 배경

결제 흐름이 복잡해지면 안정적인 운영을 위해 다음 두 가지가 필수적이다.

1. 이력 추적: 특정 결제 건의 상태 변화를 시간 순으로 추적 가능
2. 지표 모니터링: 승인 지연 급증, 에러율 상승 등 이상 징후를 실시간 감지

이를 갖추지 않으면 장애 발생 시 사후 원인 파악만 가능하며 고객 문의 대응이 어렵다.

---

## 결제 이력 (PaymentHistory)

결제 이벤트의 상태 변경이 발생할 때마다 `PaymentHistory` 레코드를 남긴다. (상태 변경 시점과 상세 사유를 포함한 모든 이력 저장)

### 엔티티 구조

`PaymentHistory` 도메인 객체는 다음 필드로 구성된다.

|       필드       |         타입         |               설명                |
|:----------------:|:--------------------:|:---------------------------------:|
|       `id`       |        `Long`        |        PK (auto-increment)        |
| `paymentEventId` |        `Long`        |     대상 `PaymentEvent`의 FK      |
|    `orderId`     |       `String`       |     주문 식별자 (검색/필터용)     |
| `previousStatus` | `PaymentEventStatus` |   변경 전 상태 (생성 시 `null`)   |
| `currentStatus`  | `PaymentEventStatus` |           변경 후 상태            |
|     `reason`     |       `String`       | 변경 사유 (TEXT, PG 응답 코드 등) |
| `changeStatusAt` |   `LocalDateTime`    |          상태 변경 시각           |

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

Micrometer로 결제 도메인에 특화된 지표를 수집한다.

### PaymentStateMetrics — 상태별 실시간 건수

`PaymentStateMetrics`는 `@Scheduled`로 주기적 (기본 10초)으로 DB를 폴링하여 `PaymentEventStatus`별 건수를 Gauge로 갱신한다.

- `@PostConstruct`에서 모든 상태에 대해 Gauge를 사전 등록
- `ConcurrentHashMap<PaymentEventStatus, AtomicLong>`으로 값 관리
- 폴링 쿼리는 `status` 컬럼의 인덱스를 활용한 `COUNT ... GROUP BY status` 단일 쿼리로 실행
- 10초 주기의 경량 집계이므로 일반 트래픽 환경에서 DB 부하는 미미
- 트래픽이 많을 경우 읽기 전용 레플리카를 활용하거나 폴링 주기를 늘려 DB 부하 분산 가능

### PaymentTransitionMetrics — 상태 전환 추적

`PaymentTransitionMetrics`는 상태 전환이 발생할 때마다 Counter를 증가시키고, 전환 소요 시간을 Timer로 기록한다.

- `@PaymentStatusChange` AOP 어노테이션과 `PaymentStatusMetricsAspect`로 자동 수집
- `PaymentStatusMetricsAspect`는 `@Around` 어드바이스로 다음을 수행

1. 메서드 실행 전 `PaymentEvent`에서 `fromStatus`와 `lastStatusChangedAt` 추출
2. 메서드 실행 후 결과에서 `toStatus` 추출
3. 전이 주체 (`trigger`) 결정 — 호출자가 `@Trigger` 파라미터로 값을 넘겼으면 그 값을, 없으면 `@PaymentStatusChange` 애노테이션의 고정값을 쓴다
4. `Duration`을 계산하여 전환 메트릭 기록 호출

### PaymentHealthMetrics — 이상 징후 감지

`PaymentHealthMetrics`는 건강 지표를 폴링 (기본 10초)으로 수집한다.

- `IN_PROGRESS` 상태가 설정 시간 이상 지속된 건수를 수집
- 임계값은 `application.yml`의 `metrics.payment.health.thresholds.*` 프로퍼티로 외부 주입

### PgApiMetrics — PG API 성능 추적

PG API 호출의 성공/실패 횟수 (Counter)와 레이턴시 분포 (Timer, p50/p95/p99 퍼센타일)를 수집한다.

- `@ApiMetric` 어노테이션은 `Type` enum으로 `SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`를 구분
- `@ErrorCode` 파라미터 어노테이션으로 에러 코드를 태그에 포함

---

## 어드민 페이지

결제 이벤트 현황 조회 어드민 페이지를 Thymeleaf 기반 서버사이드 렌더링으로 구현했다.

### API 엔드포인트

|                경로                | 메서드 |                   설명                   |         파라미터          |
|:----------------------------------:|:------:|:----------------------------------------:|:-------------------------:|
|      `/admin/payments/events`      | `GET`  | 결제 이벤트 목록 (페이징, 주문 ID 검색)  | `page`, `size`, `orderId` |
| `/admin/payments/events/{eventId}` | `GET`  | 이벤트 상세 (주문 정보 + 상태 전환 이력) |     `eventId` (path)      |
|     `/admin/payments/history`      | `GET`  |     이력 목록 (페이징, 주문 ID 검색)     | `page`, `size`, `orderId` |

이벤트 상세 페이지는 결제 내역과 상태 전환 타임라인을 한 화면에 제공하여, 개별 결제 건의 전체 처리 과정을 쉽게 파악하도록 돕는다.

![Grafana 대시보드](https://github.com/user-attachments/assets/0bf123ea-0b32-4a89-8368-34734e40c8b6)

![어드민 페이지](https://github.com/user-attachments/assets/92aee152-fa7a-4570-b1d7-ad3191e9a121)


---

## 운영 연동 — Prometheus + Grafana

### 인프라 구성

|   서비스   |  포트  |                               역할 |
|:----------:|:------:|-----------------------------------:|
| Prometheus | `9090` |         메트릭 수집 및 저장 (TSDB) |
|  Grafana   | `3000` | 대시보드 시각화 (admin / admin123) |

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

Grafana는 Prometheus를 기본 데이터소스 (`provisioning/datasources/prometheus.yml`)로 사전 등록하여, 별도 설정 없이 대시보드를 즉시 사용할 수 있다.

---

## 이후 변화

Phase 3 시점 이후 관측 인프라가 확장됐다.

- 분산 트레이스 (Tempo) + 로그 (Loki/Promtail) 통합
- 4서비스 공통 `DependencyHealthMetrics`(`dependency_up`폴링 게이지) 도입
- Prometheus 알람 규칙 4그룹 (coordinator/guard-skip/dlq/availability) 평가 인프라 + Toxiproxy 장애 주입 드릴 구축

---

## 관련 위키

- [결제 상태 관리](state-management) — `PaymentEvent` 8상태 머신 + EOS 컨슈머 모델
- [구조화된 로깅](structured-logging) — LogFmt 기반 로깅 체계, Promtail/Loki 연동

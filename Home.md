# Payment Platform Wiki

결제 플랫폼 프로젝트의 각 단계별 설계 결정, 구현 세부 내용, 트레이드오프를 기록한 공간이다.

> 🚧 **현재 진행 중 — Phase 6 (MSA 분리 + Kafka 양방향 + 분산 트레이싱)**  
> 관련 문서들은 작업 중 상태이며, 내용이 수시로 업데이트될 수 있다.

---

## 🏗 아키텍처

- [Architecture](architecture) — 4서비스 MSA + hexagonal 6패키지 구조, 통신·인프라 토폴로지

---

## 🌐 MSA & 메시징

- [MSA 전환](msa-transition) — 모놀리스에서 4서비스 분해, 끊은 결합 ↔ 새로 만든 자산
- [이벤트 드리븐 코레오그래피](event-driven-choreography) — Kafka 토픽 카탈로그와 3자 시퀀스
- [Outbox 패턴](outbox-pattern) — 트랜잭션과 발행을 한 RDB로 묶는 발행 보장 (3 모델 비교)
    - [Outbox 채널 디스패치](outbox-channel-dispatch) — pg-service 패턴 B 상세 (in-memory channel + OTel/MDC 핸드오프)
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) — at-least-once + two-phase lease 멱등 소비 + DLQ
- [분산 트레이싱](trace-propagation) — OTel + Kafka 헤더 + 가상 스레드 컨텍스트 전파

---

## 📋 개발 여정

|             Phase             | 목표                               | 문서                                                                                                                                                                                      |
|:-----------------------------:|:---------------------------------|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
|            Phase 1            | 데이터 정합성 확립                       | [교차 검증 연동](cross-validation)                                                                                                                                                            |
|            Phase 2            | 결합도 해소 및 자가 복구력                  | [트랜잭션 범위 최소화](tx-scope) · [상태 기반 복구 모델 및 재시도 로직](retry-recovery)                                                                                                                        |
|            Phase 3            | 운영 가시성 및 안정성                     | [시나리오 테스트](scenario-test) · [구조화된 로깅](structured-logging) · [결제 이력 추적 및 모니터링](metrics)                                                                                                  |
|            Phase 4            | 데이터 정합성 심화 및 중복 제어               | [보상 TX 실패 대응](compensation-tx) · [Checkout 멱등성 보장](idempotency)                                                                                                                         |
|            Phase 5            | 비동기 결제 아키텍처 전환                   | [비동기 Outbox · 가상 스레드 기반 결제 플로우](async-outbox) · [도메인 상태 머신과 백오프 기반 재시도](state-management)                                                                                               |
| 🚧 **Phase 6**<br/>**`작업 중`** | **MSA 분리 + Kafka 양방향 + 분산 트레이싱** | [MSA 전환](msa-transition) · [이벤트 드리븐 코레오그래피](event-driven-choreography) · [Outbox 패턴](outbox-pattern) · [메시지 전달 보장 + dedupe](message-delivery-and-dedupe) · [분산 트레이싱](trace-propagation) |
|              ETC              | 설계 유연성                           | [전략 패턴 기반 멀티 PG 연동](pg-strategy)                                                                                                                                                        |
|              ETC              | AI 기반 개발 워크플로우                   | [서브에이전트 기반 6단계 워크플로우](ai-workflow)                                                                                                                                                      |

---

- [Benchmark-Report](Benchmark-Report) — Sync vs Async 전략 TPS·레이턴시 정량 비교

# Payment Platform Wiki

결제 플랫폼 프로젝트의 각 단계별 설계 결정, 구현 세부 내용, 트레이드오프를 기록한 공간입니다.

---

## 📋 개발 여정

|  Phase  | 목표                 | 문서                                                                                              |
|:-------:|:-------------------|:------------------------------------------------------------------------------------------------|
| Phase 1 | 데이터 정합성 확립         | [교차 검증 연동](cross-validation.md)                                                                 |
| Phase 2 | 결합도 해소 및 자가 복구력    | [트랜잭션 범위 최소화](tx-scope.md) · [상태 기반 복구 모델 및 재시도 로직](retry-recovery.md)                          |
| Phase 3 | 운영 가시성 및 안정성       | [시나리오 테스트](scenario-test.md) · [구조화된 로깅](structured-logging.md) · [결제 이력 추적 및 모니터링](metrics.md) |
| Phase 4 | 데이터 정합성 심화 및 중복 제어 | [보상 TX 실패 대응](compensation-tx.md) · [Checkout 멱등성 보장](idempotency.md)                           |
| Phase 5 | 비동기 결제 아키텍처 전환     | [비동기 Outbox & 가상 스레드 기반 결제 플로우](async-outbox.md)                                                |
|   ETC   | 설계 유연성             | [전략 패턴 기반 PG 독립성 확보](pg-strategy.md)                                                            |

---

## 🏗 아키텍처

- [Architecture](architecture.md) — 도메인 구성, 레이어 규칙, Internal Receiver 패턴, 패키지 상세

---

## 📊 벤치마크

- [Benchmark-Report](Benchmark-Report) — Sync vs Async 전략 TPS·레이턴시 정량 비교

## 🏠 [Home](Home)

---

## 🏗 아키텍처

[Architecture](architecture)

---

## 🌐 MSA & 메시징

- [MSA 전환](msa-transition)
- [이벤트 드리븐 코레오그래피](event-driven-choreography)
- [재고 캐시 보상 회복 — Lua atomic](stock-cache-recovery)
    - [재고 선차감 게이트 상품 단위 분해](stock-gate-per-product)
- [Outbox 패턴](outbox-pattern)
    - [채널 디스패치 (패턴 B 상세)](outbox-channel-dispatch)
- [메시지 전달 보장 + dedupe](message-delivery-and-dedupe)
- [결제 복구 모델](payment-recovery-model)
- [PG 결제 확인 흐름](pg-confirm-flow)
    - [MySQL Index Merge 데드락](pg-inbox-index-merge-deadlock)
    - [결제 처리량 측정과 병목 개선](payment-throughput)
- [분산 트레이싱](trace-propagation)

---

## 🗺️ 개발 여정

**Phase 1 · 데이터 정합성 확립**

- [교차 검증 연동](cross-validation)

**Phase 2 · 결합도 해소 및 자가 복구력**

- [트랜잭션 범위 최소화](tx-scope)
- [상태 기반 복구 모델 및 재시도 로직](retry-recovery)

**Phase 3 · 운영 가시성 및 안정성**

- [시나리오 테스트](scenario-test)
- [구조화된 로깅](structured-logging)
- [결제 이력 추적 및 모니터링](metrics)

**Phase 4 · 데이터 정합성 심화 및 중복 제어**

- [보상 TX 실패 대응](compensation-tx)
- [Checkout 멱등성 보장](idempotency)

**Phase 5 · 비동기 결제 아키텍처 전환**

- [비동기 Outbox & 가상 스레드 기반 결제 플로우](async-outbox)
- [결제 상태 관리 — 도메인 상태 머신과 백오프 기반 재시도](state-management)

**ETC · 설계 유연성**

- [전략 패턴 기반 멀티 PG 연동](pg-strategy)

**ETC · AI 기반 개발 워크플로우**

- [서브에이전트 기반 4단계 워크플로우](ai-workflow)

---

## 📊 벤치마크

- [동기·비동기 전환 (Phase 5)](Benchmark-Report)
- [MSA 데드락·완료 지연 개선](pg-inbox-index-merge-deadlock)
- [MSA 결제 처리 병목 개선](payment-throughput)

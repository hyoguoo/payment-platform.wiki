# 구조화된 로깅 — 결제 흐름 추적 가능한 로그 설계

> Phase 3 · 운영 가시성 및 안정성

---

## 문제 배경

결제 플로우는 여러 서비스와 비동기 처리 단계를 거친다.
기존 자유 형식 로그는 이슈 발생 시 다음 문제가 있었다:

- 특정 주문의 흐름을 추적하려면 여러 로그를 수동으로 이어 붙여야 함
- `System.out.println` 수준의 로그는 Kibana/Elasticsearch에서 검색·집계 불가
- 민감 정보(카드번호, 개인정보)가 로그에 그대로 남을 수 있음
- 비동기 처리 중 성능 저하가 발생하면 원인 파악이 어려움

---

## 구조화된 로그 포맷 (LogFmt)

Key-Value 쌍으로 구성된 LogFmt 형식을 채택했다.

```
level=INFO ts=2026-04-01T10:23:45Z traceId=abc123 domain=payment event=CONFIRM_REQUESTED orderId=ORDER-001 amount=50000
level=INFO ts=2026-04-01T10:23:45Z traceId=abc123 domain=payment event=OUTBOX_ENQUEUED orderId=ORDER-001
level=INFO ts=2026-04-01T10:23:46Z traceId=abc123 domain=payment event=TOSS_API_CALLED orderId=ORDER-001 latencyMs=320
level=INFO ts=2026-04-01T10:23:46Z traceId=abc123 domain=payment event=CONFIRM_DONE orderId=ORDER-001
```

`traceId`를 통해 하나의 결제 요청에 속한 모든 로그를 연결할 수 있다.

---

## 도메인 이벤트 기반 로깅

결제 상태가 변경될 때 도메인 이벤트를 발행하고, `@EventListener`에서 로그를 기록한다.
비즈니스 로직과 로깅 관심사를 분리할 수 있다.

```
PaymentEvent 상태 변경
    ↓ @PublishDomainEvent
PaymentStatusChangedEvent 발행
    ↓ @EventListener
DomainEventLoggingAspect → LogFmt 형식으로 기록
```

---

## 민감 정보 마스킹

`MaskingPatternLayout`을 통해 로그 출력 전에 카드번호, 이메일 등 패턴을 자동 마스킹한다.

```
원본: cardNumber=1234-5678-9012-3456
마스킹 후: cardNumber=1234-****-****-3456
```

---

## 성능 저하 방지

Logger 호출 자체가 느린 직렬화나 포맷팅을 동기적으로 수행하면 결제 처리 응답시간에 영향을 준다.
Logback의 `AsyncAppender`를 사용하여 로그 기록을 별도 스레드로 분리했다.

---

## 운영 연동

ELK 스택(Elasticsearch + Logstash + Kibana)과 연동하여 구조화된 로그를 인덱싱·시각화한다.

<img width="80%" alt="Kibana 로그 대시보드" src="https://github.com/user-attachments/assets/92aee152-fa7a-4570-b1d7-ad3191e9a121">

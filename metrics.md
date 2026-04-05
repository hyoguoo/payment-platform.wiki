# 결제 이력 추적 및 핵심 지표 모니터링

> Phase 3 · 운영 가시성 및 안정성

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

```
PaymentEvent 상태 변경
    ↓ @EventListener
PaymentHistoryEventListener
    ↓
PaymentHistory INSERT (이전 상태 → 이후 상태, 변경 사유, 타임스탬프)
```

어드민 페이지에서 결제 이벤트별 상태 전환 이력을 조회할 수 있다.

---

## 커스텀 메트릭

Micrometer를 통해 결제 도메인에 특화된 지표를 수집한다.

| 메트릭                  | 설명                                                |
|----------------------|---------------------------------------------------|
| `payment.state`      | 현재 각 상태(`IN_PROGRESS`, `DONE`, `FAILED` 등)의 결제 건수 |
| `payment.transition` | 상태 전환 횟수 (태그: from, to)                           |
| `payment.health`     | DONE 비율, FAILED 비율 — 전체 결제 건강도 지표                 |
| `toss.api.latency`   | Toss API 호출 레이턴시 분포                               |

### 왜 상태 카운터가 필요한가

HTTP 성공률(2xx 비율) 만으로는 비동기 플로우에서 실제 결제 성공 여부를 알 수 없다.
`202 Accepted`는 항상 성공을 반환하지만, 이후 비동기 처리가 실패할 수 있다.
`payment.state` 메트릭으로 `FAILED` 급증을 독립적으로 감지한다.

---

## 어드민 페이지

운영팀이 코드 없이 결제 이벤트 현황을 조회할 수 있는 어드민 페이지를 구현했다.

- `GET /admin/payments/events` — 결제 이벤트 목록 (상태 필터, 페이징)
- 이벤트 상세 → 주문 정보 + 상태 전환 이력 조회

<img width="80%" alt="어드민 페이지 및 Grafana 대시보드" src="https://github.com/user-attachments/assets/0bf123ea-0b32-4a89-8368-34734e40c8b6">

---

## 운영 연동

Prometheus가 메트릭을 수집하고, Grafana 대시보드에서 시각화한다.

- `http://localhost:9090` — Prometheus
- `http://localhost:3000` — Grafana (admin/admin123!)

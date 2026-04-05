# 비동기 Outbox & 가상 스레드 기반 결제 플로우

> Phase 5 · 비동기 결제 아키텍처 전환

---

## 문제 배경

동기 전략에서는 HTTP 스레드가 Toss API 응답을 기다리는 동안 블로킹된다.

```
[HTTP Thread]
  accept request
  TX1: DB write
  → Toss API (100ms ~ 3,500ms 대기) ← 스레드 블로킹
  TX2: DB write
  return response
```

Toss API 지연이 길수록 동시에 블로킹되는 스레드 수가 증가한다.
Tomcat 스레드 풀(기본 200개)이 포화되면 신규 요청을 받지 못하고 대기 큐가 쌓인다.

고지연 환경(2~3.5초) 실측에서 Sync 전략은 TPS 54.1, 요청 유실 1,945건이 발생했다.

---

## 아키텍처 전환

### Outbox 패턴

결제 확인 요청을 받으면 즉시 `PaymentOutbox(PENDING)`을 DB에 기록하고 202를 반환한다.
실제 Toss API 호출은 별도 워커가 비동기로 처리한다.

```mermaid
flowchart TD
    classDef client fill: #FFFFFF, stroke: #333, color: #000
    classDef process fill: #E1F5FF, stroke: #0078D4, color: #000
    classDef tx fill: #FFF2CC, stroke: #D79B00, color: #000
    classDef worker fill: #E8F5E9, stroke: #2E7D32, color: #000
    classDef fallback fill: #FADAD8, stroke: #B85450, color: #000
    classDef response fill: #F5F5F5, stroke: #333, color: #000
    Client(["클라이언트"]):::client

    subgraph Outbox["Async 전략 (기본값)"]
        O1["confirm() 호출"]:::process
        O2["단일 TX: IN_PROGRESS + 재고 감소\n+ PaymentOutbox(PENDING)"]:::tx
        O3(["202 Accepted\n← HTTP 스레드 즉시 해방"]):::response
        O4["AFTER_COMMIT 이벤트 발행"]:::process
        O5["channel.offer(orderId)\n비블로킹"]:::process

        subgraph Workers["OutboxImmediateWorker (고성능/실시간)"]
            W1["channel.take()\nblocking wait"]:::worker
            W2["claimToInFlight\nREQUIRES_NEW TX"]:::tx
            W3["Toss API 호출\n(HTTP 스레드와 분리)"]:::worker
            W4["TX: PaymentEvent DONE\nPaymentOutbox DONE"]:::tx
        end

        OFB["OutboxWorker\n폴링 폴백 (fixedDelay 2s)\n큐 오버플로우 / 서버 재시작 복구"]:::fallback
        O1 --> O2 --> O3
        O2 --> O4 --> O5
        O5 -->|" offer() true "| W1
        O5 -->|" offer() false (큐 가득 참) "| OFB
        W1 --> W2 --> W3 --> W4
    end

    Client --> O1
```

---

## LinkedBlockingQueue + 가상 스레드 워커

`@Async + @TransactionalEventListener` 방식(Round 1)에서 문제가 발생했다.
HTTP 스레드가 이벤트 처리를 직접 실행하기 때문에 고부하 시 DB 커넥션 고갈이 재현됐다(T3 참고).

이를 해결하기 위해 `LinkedBlockingQueue` 기반 채널로 전환했다.

```
[HTTP Thread]
  channel.offer(orderId)  ← 비블로킹, 즉시 반환
  return 202

[OutboxImmediateWorker (VT)]
  channel.take()  ← 블로킹 대기
  Toss API 호출
  DB 업데이트
```

HTTP 스레드는 채널에 ID만 넣고 반환한다.
워커는 가상 스레드(Virtual Thread)로 실행되어, 채널에서 꺼낸 항목을 처리하는 동안 플랫폼 스레드를 블로킹하지 않는다.

### 채널 풀 상황 처리

`channel.offer()`가 `false`를 반환하면(채널 가득 참) `OutboxWorker`가 폴링 폴백으로 처리한다.
또한 서버 재시작 시 채널이 비워지므로, `OutboxWorker`가 DB의 `PENDING` 레코드를 주기적으로 재처리하여 누락을 방지한다.

---

## 벤치마크 결과 (Round 9 — 최종)

|     네트워크 지연 환경     |    전략     |       TPS       | Confirm 응답 (med) | E2E Latency (med) |     요청 유실     |
|:------------------:|:---------:|:---------------:|:----------------:|:-----------------:|:-------------:|
| **고지연** (2.0~3.5s) |   Sync    |      54.1       |     6,157ms      |      3,190ms      |     1,945     |
| **고지연** (2.0~3.5s) | **Async** | **79.8 (+47%)** |    **5.3ms**     |    **2,820ms**    | **0 (-100%)** |
| **저지연** (0.1~0.3s) | **Sync**  |      106.4      |      210ms       |       211ms       |       0       |
| **저지연** (0.1~0.3s) |   Async   |      93.5       |      6.3ms       |       305ms       |       0       |

고지연 환경에서 Async 전략이 TPS 47% 상승, 요청 유실 100% 감소를 기록했다.
저지연 환경에서는 Sync가 약간 유리한데, Outbox 비동기 처리 오버헤드(채널 offer, DB PENDING 기록)가 추가되기 때문이다.

전체 측정 히스토리와 시행착오는 [Benchmark-Report](Benchmark-Report) 참고.

---

## 참고

- 블로그
  포스트: [비동기 결제 처리 플로우 구현 — Outbox 패턴부터 LinkedBlockingQueue Worker까지](https://hyoguoo.github.io/blog/async-payment-flow)

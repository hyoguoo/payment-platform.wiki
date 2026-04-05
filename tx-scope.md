# 트랜잭션 범위 최소화 — DB 커넥션 점유 최적화

> Phase 2 · 결합도 해소 및 자가 복구력

---

## 문제 배경

초기 구현에서 결제 확인 플로우가 단일 트랜잭션 안에 외부 API 호출을 포함하고 있었다.

```
TX START
  재고 감소 (DB write)
  PaymentEvent 상태 변경 (DB write)
  Toss API 호출 ← 100ms ~ 3,500ms 블로킹
  DB 업데이트
TX COMMIT
```

외부 API 호출 시간 동안 DB 커넥션이 점유된 채 대기한다.
고부하 환경에서 Toss API 지연(평균 수백ms ~ 수초)이 누적되면 HikariCP 커넥션 풀이 빠르게 고갈된다.

---

## 해결 접근법

트랜잭션을 분리하여 외부 API 호출을 트랜잭션 바깥으로 이동했다.

### 변경 전

```
[TX1: 재고 감소 + 상태 변경] → [Toss API 호출 (TX 안)] → [TX2: 결과 반영]
```

### 변경 후

```
[TX1: 재고 감소 + 상태 변경]
  ↓ TX COMMIT — 커넥션 반납
[Toss API 호출 (트랜잭션 없음)]
  ↓
[TX2: 결과 반영]
```

TX1 커밋 후 커넥션이 즉시 풀로 반납되므로, Toss API 대기 시간 동안 다른 요청이 커넥션을 사용할 수 있다.

---

## 보상 트랜잭션 필요성

TX1이 커밋된 상태에서 Toss API 호출이 실패하면 재고가 감소된 상태로 남는다.
외부 호출을 트랜잭션 밖으로 분리하는 대가로, 실패 시 TX1을 되돌리는 보상 트랜잭션이 필요해진다.

```
TX1 (재고 감소) → Toss API 실패 → 보상 TX (재고 복구)
```

보상 트랜잭션의 복잡성에 대해서는 [보상 TX 실패 대응](compensation-tx.md) 참고.

---

## 결과

<img width="80%" alt="트랜잭션 분리 전후 비교" src="https://github.com/user-attachments/assets/ff19dac9-a717-4b5d-96e9-de60d199e10a">

---

## 참고

- 블로그 포스트: [트랜잭션 범위 최소화를 통한 성능 및 안정성 향상](https://hyoguoo.github.io/blog/minimize-transaction-scope)

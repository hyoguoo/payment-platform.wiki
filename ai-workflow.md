# AI 코드 생성의 통제 — 서브에이전트 기반 4단계 워크플로우

> ETC · AI 기반 개발 워크플로우

---

## 문제 배경

AI가 코드를 작성하는 환경에서 개발의 성패는 생성된 코드를 얼마나 정밀하게 검증하고 통제하느냐에 달려 있다.

- AI는 신속하게 작업을 수행하지만 주변 시스템과의 정합성을 깨뜨릴 위험이 있으며, 문제 발생 지점 추적의 어려움 존재
- 같은 세션이 코드를 작성하고 스스로 리뷰하면, 자신의 결정을 정당화하는 방향으로 판정이 흐르기 때문에 자기 검증의 신뢰도가 보장되지 않음

이를 해결하기 위해 작성자와 검증자를 분리하는 서브에이전트(별도 컨텍스트로 실행되는 독립 AI 세션) 구조를 도입했다.
초기에는 모든 단계를 9개 전문 페르소나가 대행하는 6단계 체계로 운영했으나, 운영하며 드러난 비용을 반영해 현재의 4단계 체계로 개편했다 (말미의 개편 이력 참고).

현 체계의 핵심은 **선택적 격리**다.

- 격리 자체가 목적이 아니라, 독립 시각이 가치 있는 곳에만 격리 비용을 지불
- 검토(게이트 판정, 코드 리뷰)와 구현(태스크 실행)만 서브에이전트로 격리
- 인터뷰, 설계, 태스크 분해, 최종 검증, 문서 정리는 메인 스레드가 직접 수행

---

## 워크플로우 4단계 구조

요구사항 분석부터 PR 생성까지 전체 작업을 4단계로 분리하고, 각 단계에서 사전 브리핑(as-is, 현재 상태)과 완료 브리핑(to-be, 변경 후 상태)을 통해 개발자에게 판단 근거를 제공한다.

```mermaid
flowchart TB
    IDLE([idle])
    IDLE --> DISCUSS

    subgraph DISCUSS ["1. Discuss"]
        direction TB
        D_PRE[/"사전 브리핑 (as-is 플로우차트)"/]
        D_USER1{{개발자 승인 / 정정}}
        D_PRE --> D_USER1
        D_USER1 -->|정정| D_PRE
        D_MAIN["메인: 인터뷰 + 설계 문서 작성"]
        D_USER1 -->|ok| D_MAIN

        subgraph D_GATE ["게이트, 최대 2라운드"]
            D_JUDGE["Reviewer + Domain Expert (병렬 판정)"]
        end

        D_MAIN --> D_JUDGE
        D_JUDGE -->|revise| D_MAIN
        D_POST[/"완료 브리핑 (to-be 플로우차트)"/]
        D_JUDGE -->|pass| D_POST
    end

    D_STOP{{개발자 확인}}
    D_POST --> D_STOP
    D_STOP --> PLAN

    subgraph PLAN ["2. Plan"]
        direction TB
        P_MAIN["메인: 태스크 분해, PLAN 작성"]

        subgraph P_GATE ["게이트, 최대 2라운드"]
            P_JUDGE["Reviewer (+조건부 Domain Expert)"]
        end

        P_MAIN --> P_JUDGE
        P_JUDGE -->|revise| P_MAIN
        P_FAIL["fail은 discuss로 복귀"]
        P_JUDGE -->|fail| P_FAIL
        P_POST[/"요약 브리핑"/]
        P_JUDGE -->|pass| P_POST
    end

    P_STOP{{개발자 확인}}
    P_POST --> P_STOP
    P_STOP --> EXECUTE

    subgraph EXECUTE ["3. Execute"]
        direction TB
        E_LOAD[활성 태스크 로드]

        subgraph E_ROUND ["태스크 루프, 태스크당 1회"]
            E_IMP["Implementer (TDD 또는 단일 산출물)"]
        end

        E_LOAD --> E_IMP
        E_NEXT{다음 태스크?}
        E_IMP --> E_NEXT
        E_NEXT -->|있음| E_LOAD
        E_DONE[모든 태스크 완료]
        E_NEXT -->|없음| E_DONE
    end

    E_STOP{{개발자 확인}}
    E_DONE --> E_STOP
    E_STOP --> SHIP

    subgraph SHIP ["4. Ship"]
        direction TB
        S_DIFF["전체 diff"]

        subgraph S_ROUND ["리뷰 라운드"]
            S_JUDGE["Reviewer + Domain Expert (병렬 판정)"]
        end

        S_DIFF --> S_JUDGE
        S_LIST["findings 분류 (critical / major / minor)"]
        S_JUDGE --> S_LIST
        S_USER{{개발자: 항목별 수정 여부 결정}}
        S_LIST --> S_USER
        S_FIX["Implementer 수정 dispatch"]
        S_USER -->|수정 승인| S_FIX
        S_FIX --> S_JUDGE
        S_GATE{{개발자: 마무리 진행 확인}}
        S_USER -->|리뷰 종료| S_GATE
        S_VERIFY["메인: 전체 테스트 + 통합테스트 + 린트"]
        S_GATE --> S_VERIFY
        S_DOCS["context 문서 갱신, 완료 브리핑, 아카이브"]
        S_VERIFY --> S_DOCS
        S_PR["메인: push + PR 생성"]
        S_DOCS --> S_PR
        S_FINAL["작업 완료"]
        S_PR --> S_FINAL
    end

    classDef default fill: #f9f9f9,stroke: #999,color: #333
    style D_USER1 fill: #FFE0B2,stroke: #F57C00,color: #333
    style D_STOP fill: #FFE0B2,stroke: #F57C00,color: #333
    style P_STOP fill: #FFE0B2,stroke: #F57C00,color: #333
    style E_STOP fill: #FFE0B2,stroke: #F57C00,color: #333
    style S_USER fill: #FFE0B2,stroke: #F57C00,color: #333
    style S_GATE fill: #FFE0B2,stroke: #F57C00,color: #333
    style D_PRE fill: #E3F2FD,stroke: #1565C0,color: #333
    style D_POST fill: #E3F2FD,stroke: #1565C0,color: #333
    style P_POST fill: #E3F2FD,stroke: #1565C0,color: #333
    style P_FAIL fill: #FFCDD2,stroke: #C62828,color: #333
```

|   단계    |             목적             |     메인 스레드 직접 수행     |                서브에이전트                |
|:-------:|:--------------------------:|:--------------------:|:------------------------------------:|
| Discuss |     도메인 지식 동기화 및 설계 합의     |    인터뷰, 설계 문서 작성     |       Reviewer, Domain Expert        |
|  Plan   |     설계를 실행 가능한 태스크로 분해     |   태스크 분해, PLAN 작성    |     Reviewer (조건부 Domain Expert)     |
| Execute |       TDD 기반 점진적 구현        |       오케스트레이션        |             Implementer              |
|  Ship   | 코드 리뷰, 최종 검증, 문서 정리, PR 생성 | 테스트 실행, 문서, 아카이브, PR | Reviewer, Domain Expert, Implementer |

---

## 서브에이전트 3종

각 에이전트 정의는 `.claude/agents/`에 단일 관리되며, 모델은 역할의 빈도와 영향도에 따라 차등 배치한다.

|     에이전트      |  모델  |                        역할                         |
|:-------------:|:----:|:-------------------------------------------------:|
|   Reviewer    | 고지능  |      단계별 체크리스트 + 일반 품질 검토, 실패 근거를 찾는 쪽으로 편향       |
| Domain Expert | 최고지능 | 결제 도메인 리스크 전담 — 돈이 새는 경로, 상태 전이, 멱등성, race window |
|  Implementer  | 중간지능 |         PLAN 단일 태스크의 TDD 실행과 리뷰 수정, 커밋 생성         |

판정 출력은 파일이 아닌 에이전트의 최종 메시지로 반환한다.

- 판정(pass / revise / fail) + findings(심각도, 위치, 문제, 근거, 제안)
- 모든 finding은 파일 경로와 라인 번호 또는 산출물 발췌를 근거로 인용해야 함
- 판정 규칙은 기계적 — critical 1건 이상이면 fail, major만 있으면 revise, minor뿐이면 pass

---

## 핵심 설계 원칙

### 선택적 격리

검토와 구현만 서브에이전트로 격리하고, 나머지는 메인 스레드가 직접 수행한다.

- 메인이 만든 산출물을 메인이 판정하면 자기 승인이 되므로, 게이트 판정과 코드 리뷰는 반드시 격리
- 반대로 설계와 태스크 분해를 저지능 모델의 서브에이전트에 위임하면 품질이 하락 — 고지능 메인이 직접 수행
- 테스트 실행이나 PR 생성처럼 창의성이 없는 결정론적 작업은 격리 이득이 없으므로 메인이 직접 수행

### 병렬 판정

Reviewer와 Domain Expert는 같은 라운드에서 단일 메시지로 동시에 호출하여 독립 판정을 유지한다.

- Reviewer: 코드 품질, 아키텍처 규칙, 테스트 커버리지 관점
- Domain Expert: 도메인 리스크, 상태 전이 정합성, 멱등성 관점
- 순차 호출하면 두 번째 판정이 첫 번째 결과에 오염되므로 금지, 서로의 출력도 참조하지 않음

### 검토 입력의 강화

판정의 깊이는 입력의 질에 비례하므로, dispatch 시 검토 대상 외의 참고 자료를 명시한다.

- 검토 대상(문서 또는 diff 범위) + 단계별 체크리스트 + 설계 결정 사항 + 축적된 도메인 함정 문서
- Domain Expert는 산출물의 서술을 믿지 않고 실제 소스를 직접 읽어 교차 검증할 의무를 가짐

### 브리핑과 개발자 개입

게이트 라운드 진입 전과 통과 후, 메인 스레드가 개발자에게 브리핑을 제시한다.

- 사전 브리핑: 현재 이해한 문제, as-is 플로우차트, 이번 단계에서 결정할 것, 열린 질문
- 완료 브리핑: 결정된 접근, to-be 플로우차트, 핵심 결정 사항, 트레이드오프
- 메서드명이나 클래스명 대신 도메인 용어와 Mermaid 플로우차트를 포함하여, 개발자가 비즈니스 흐름 수준에서 방향을 판단할 수 있도록 구성
- 브리핑은 별도 파일이 아니라 설계 문서와 PLAN 문서의 상단 섹션으로 작성

### 단계 완료 후 정지

각 단계가 끝나면 반드시 멈추고 개발자의 명시적 확인을 기다린다.

- AI가 다음 단계로 자동 진행하는 것을 차단
- 이 정지 지점이 개발자가 전체 프로세스의 주도권을 유지하는 핵심 장치

### 판정 기록의 영속화

판정 자체는 대화로 처리하되, 결정의 흔적은 살아있는 문서에 남긴다.

- 게이트 판정의 핵심 findings는 설계 문서와 PLAN의 결정 사항에 반영하는 것으로 종결
- ship 리뷰의 findings는 PLAN 하단 리뷰 처리 섹션에 채택 / 스킵과 사유를 기록
- 작업 완료 시 완료 브리핑 문서가 전체 이력(결정, 리뷰, 수치)의 단일 진실 공급원이 되어 아카이브로 이동

---

## 단계별 상세

### 1. Discuss — 설계 논의

구현 전에 도메인 문제를 정의하고 접근 방향을 합의하는 단계다.

```mermaid
flowchart TB
    A[TOPIC 확정] --> B[/"사전 브리핑 (as-is 플로우차트)"/]
    B --> C{{개발자 승인?}}
    C -->|정정| B
    C -->|ok| D["메인: 인터뷰 (4트랙 모호함 해소)"]
    D --> E["메인: 설계 문서 작성"]

    subgraph F ["게이트, 최대 2라운드"]
        F1["Reviewer + Domain Expert (병렬 판정)"]
    end

    E --> F1
    F1 -->|revise| E
    G[/"완료 브리핑 (to-be 플로우차트)"/]
    F1 -->|pass| G
    classDef default fill: #f9f9f9,stroke: #999,color: #333
    style B fill: #E3F2FD,stroke: #1565C0,color: #333
    style C fill: #FFE0B2,stroke: #F57C00,color: #333
    style G fill: #E3F2FD,stroke: #1565C0,color: #333
```

메인 스레드가 개발자와 직접 질의응답하며 설계 문서를 작성한다.

- 인터뷰는 범위, 제약, 산출물, 검증의 4트랙이 모두 해소될 때까지 진행하며, 코드 조사만으로 결론 내리지 않도록 일정 주기로 개발자에게 직접 질문
- 설계 문서에는 결정 사항마다 근거와 기각된 대안을 함께 기록
- 게이트에서 Reviewer는 설계 완성도를, Domain Expert는 멱등성 전략과 장애 시나리오 대응을 판정

### 2. Plan — 태스크 분해

discuss에서 합의된 설계를 구체적인 구현 태스크로 분해하고, 같은 단계 안에서 정합성 게이트까지 통과시킨다.
각 태스크에 tdd 플래그(테스트 선행 여부)와 domain_risk 플래그(도메인 리스크 존재 여부)를 부여한다.

```mermaid
flowchart TB
    A["메인: 태스크 분해, PLAN 작성"]

    subgraph B ["게이트, 최대 2라운드"]
        B1["Reviewer (+조건부 Domain Expert)"]
    end

    A --> B1
    B1 -->|revise| A
    B1 -->|fail| E["discuss로 복귀"]
    C[/"요약 브리핑"/]
    B1 -->|pass| C
    classDef default fill: #f9f9f9,stroke: #999,color: #333
    style C fill: #E3F2FD,stroke: #1565C0,color: #333
    style E fill: #FFCDD2,stroke: #C62828,color: #333
```

분해 원칙은 다음과 같다.

- 레이어 의존 순서 정렬 (port, domain, application, infrastructure, controller 순)
- 한 태스크는 한 커밋 단위, 2시간 이내
- 모든 태스크가 설계 결정에 매핑되고, 태스크 없이 증발한 결정도 없어야 함 (양방향 추적성)
- 게이트의 Reviewer가 추적성, 태스크 품질, TDD 명세를 판정하고, 도메인 리스크 태스크가 있으면 Domain Expert가 리스크 대응 태스크 매핑을 병렬 판정

### 3. Execute — TDD 구현

PLAN의 태스크를 순서대로 구현하며, 태스크당 Implementer 서브에이전트를 1회 dispatch한다.

```mermaid
flowchart TB
    A[활성 태스크 로드] --> B{tdd?}
    B -->|true| C["Implementer: RED, GREEN, REFACTOR"]
    B -->|false| D["Implementer: 단일 산출물"]
    C --> E["전체 테스트 통과 확인 + 커밋"]
    D --> E
    E --> F{다음 태스크?}
    F -->|있음| A
    F -->|없음| G[모든 태스크 완료]
    classDef default fill: #f9f9f9,stroke: #999,color: #333
```

tdd 플래그에 따라 구현 방식이 달라진다.

- tdd=true: TDD 사이클을 따름 — 실패하는 테스트 작성(RED), 구현하여 통과(GREEN), 코드 정리(REFACTOR)
- tdd=false: 설정 파일 변경 등 테스트 선행이 불필요한 작업

execute 단계에서 Reviewer나 Domain Expert를 호출하지 않는 것은 의도적인 설계다.

- 태스크 단위로 매번 판정하면 오버헤드가 큼
- 전체 diff를 한 번에 보는 ship 단계에서 일괄 판정하는 것이 더 효과적

구현 중 예상 밖 상황은 두 규칙으로 처리한다.

- 자동 수정: 컴파일 오류나 깨진 import 같은 명백한 문제는 Implementer가 직접 수정하고 커밋에 기재
- 중단 보고: DB 스키마, 레이어 경계, 빌드 의존성 변경이 필요하면 즉시 중단하고 개발자 확인을 거쳐 재진행

### 4. Ship — 리뷰와 마무리

전체 diff 교차 리뷰와 최종 검증, 문서 정리, PR 생성을 하나의 단계로 처리한다.
리뷰 통과와 마무리 사이에 개발자 게이트를 두어, 개발자가 직접 테스트할 시간을 보장한다.

```mermaid
flowchart TB
    A["전체 diff"]

    subgraph B ["리뷰 라운드"]
        B1["Reviewer + Domain Expert (병렬 판정)"]
    end

    A --> B1
    B1 --> C["findings 분류 (critical / major / minor)"]
    C --> D{{개발자: 항목별 수정 여부 결정}}
    D -->|수정 승인| E["Implementer 수정 dispatch"]
    E --> B1
    D -->|리뷰 종료| F{{개발자: 마무리 진행 확인}}
    F --> G["메인: 전체 테스트 + 통합테스트 명시 실행 + 린트"]
    G --> H["context 문서 갱신"]
    H --> I["완료 브리핑 작성 + 아카이브"]
    I --> J["메인: push + PR 생성"]
    classDef default fill: #f9f9f9,stroke: #999,color: #333
    style D fill: #FFE0B2,stroke: #F57C00,color: #333
    style F fill: #FFE0B2,stroke: #F57C00,color: #333
```

findings는 severity별로 처리 방식이 다르다.

- critical: 항목마다 개별 확인, 수정 필수
- major: 일괄 확인 후 수정 여부 결정
- minor: 일괄 건너뜀 가능
- 채택 / 스킵 결정과 사유는 PLAN의 리뷰 처리 섹션에 기록되어 세션이 끊겨도 유실되지 않음

실제 코드 수정은 메인이 아닌 Implementer 서브에이전트가 담당하고, 수정 후 재리뷰에서 새 critical이 없으면 통과한다.

마무리는 결정론적 작업이므로 메인이 체크리스트를 따라 직접 수행한다.

- 전체 테스트와 함께 통합테스트를 명시적으로 실행 — 빌드 캐시가 유효하면 통합테스트가 실제로 돌지 않는 함정 회피
- 린트 게이트(checkstyle, spotbugs)를 로컬에서 선제 차단 — CI가 PR 전수 게이트로 막기 전에 발견
- 영구 문서 갱신, 완료 브리핑 작성, 산출물 아카이브, 상태 종결, PR 생성 순서로 진행

---

## 개편 이력 — 6단계에서 4단계로

1세대 체계(2026-04 도입)는 9개 페르소나가 모든 단계를 대행하는 6단계 구조였다.
약 두 달의 운영에서 드러난 비용을 반영해 2026-06에 현 체계로 개편했다.

|  1세대의 비용   |                    구체적 증상                     |
|:----------:|:---------------------------------------------:|
|  정의의 이중화   |     에이전트 정의와 페르소나 문서가 같은 내용을 두 곳에서 중복 유지      |
| 판정 형식의 과잉  | 판정에 영향 없는 5차원 점수와 JSON 스키마, 라운드 판정 파일 126개 누적 |
| 저지능 모델의 대행 |   설계와 태스크 분해를 메인보다 낮은 지능의 서브에이전트가 수행해 품질 하락   |
|  프로세스 부산물  |  상태 문서에 완료 이력이 누적되어 17KB까지 비대, 브리핑 파일 3종 분산   |

개편의 핵심 매핑은 다음과 같다.

|         1세대 (6단계, 9페르소나)          |       현 체계 (4단계, 3에이전트)        |
|:---------------------------------:|:------------------------------:|
| Interviewer / Architect / Planner |          메인 스레드 직접 수행          |
|      Critic + Plan Reviewer       |          Reviewer 통합           |
|           Domain Expert           |      유지 (리스크 카탈로그 내장 강화)       |
|       Verifier / PR Manager       |     메인 직접 (테스트 실행, PR 생성)      |
|          plan-review 단계           |        plan 완료 게이트로 흡수         |
|        review + verify 단계         |          ship 단계로 통합           |
|       라운드 판정 파일 (JSON 스키마)        | 에이전트 최종 메시지 + PLAN 리뷰 처리 섹션 기록 |

형식에 쓰던 비용을 실질 검토 품질로 재투자한 것이 개편의 본질이다.

- 검토 에이전트에 설계 결정과 도메인 함정 문서를 명시 입력으로 제공
- 체크리스트에 동작 검증(구현 미러링 금지), 실패 경로 단언 같은 실질 품질 항목 보강
- 작성자와 검증자의 분리라는 원래의 철학은 격리 지점을 줄이는 대신 각 지점의 깊이를 키우는 방식으로 계승

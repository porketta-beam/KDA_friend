# FinProof 3차: 적대적 검증 + Golden Set 실제 엔진 실행

3차의 목적은 재보고서가 아니라 두 가지였다:
① 2차 자체 감사의 신규 결함 주장을 **독립 opus 검증자들이 반증 시도** (2차의 시뮬레이션은
엔진의 파이썬 포트였으므로 포트 오류 가능성 제거), ② 레포에 잠들어 있던 golden set 65건을
**실제 TypeScript 엔진**(`analyzeSocialContextKg`, tsx로 실행)으로 돌리기 — 1·2차 누구도
하지 않은 것.

결과: 검증자가 2차 주장 중 2건을 정정했고(아래), golden set에서 **25/65(38%) 통과**라는
시스템 수준의 새 사실이 나왔다.

## 1. 적대적 검증 결과 (주장 → 판정)

| 2차 주장 | 판정 | 비고 |
|---|---|---|
| ambiguous 룰의 `dateMatchesSensitiveEvent:false` 자기 소등 조건 | confirmed | rules.json:434-438 |
| 미얀마 쿠데타 광고, 기념일(02-01±7) 게시 시 발화 룰 0 | confirmed | 20개 룰 전수 배제 확인 |
| **같은 광고가 평시엔 caution/hold** (→"역전") | **refuted** | 아래 정정 1 |
| 플래그십 룰 examples에 "2/1 Coup 금리" 존재 (작성 의도 입증) | confirmed | rules.json:30-35 |
| 다운스트림(다국어팀·절대표현·LLM 에이전트)이 이 케이스를 잡아줌 | refuted (안전망 없음) | KG 룰 미발화 → KG 증거 0 → `social_context_risk` finding 폐기 경로 확인 |
| `humanitarian_visual` 범주 오류 (symbolType인데 termType 검사) → 영구 불발 분기 | confirmed | engine:411-412, symbols.json:537 |
| `associatedTermIds` 소비자 0 + dangling | confirmed / 세부 정정 | 미작성 id는 7종(참조 8건, ×2는 term-state-violence). 이 7종 = 유령 엣지 endpoint 7종과 **동일 집합** — 단일한 깨진 참조 레이어 |
| `edge.weight` 소비자 0 | confirmed | |
| 단문자 별칭 영구 매치 불가 | confirmed | engine:90 길이 가드 |
| substring 충돌 (coup⊂coupon, fee⊂coffee, wat⊂water) | confirmed | 활성화 레벨 |
| **"Myanmar remittance coupon" 광고가 caution/hold 오탐 발화** | **refuted** | 아래 정정 1 |

## 2. 정정 사항 (2차 → 3차)

**정정 1 — 미얀마 케이스는 "역전"이 아니라 "전면 사각지대"다.**
2차 파이썬 포트에는 룰별 국가 스코프 버그가 있었다: 실제 엔진은 룰 평가 시 term들을
**룰의 countryIds로 다시 스코프**한다(engine:378). `ambiguous_term_requires_human_review`는
`countryIds:["south_korea"]`라 미얀마 term(mmr-term-coup)이 걸러져, 쿠데타 은유 광고는
**평시에도 아무것도 발화하지 않는다**(실제 엔진으로 확인: 0 matches). 즉 caution 기준선이
없으므로 역전이 아니라, **모든 날짜에 걸친 균일한 false negative** — 룰 자신의 예시
"2/1 Coup 금리"를 영원히 못 잡는 사각지대다. 원인은 플래그십 룰의 termType 목록에서
`military_coup`(및 `political_crisis`) 누락.

**정정 2 — 진짜 "역전"은 남한 케이스에 존재한다.**
검증자가 올바른 인스턴스를 찾아냈다: `term-halloween`(termType `seasonal_context`) ×
이태원 참사(10-29). 09-15 게시 → ambiguous 룰 발화(caution/hold), **10-29 게시 →
발화 0**(ambiguous는 date 매치로 자기 소등, disaster_date_financial_metaphor는
`event_mechanism` termType만 받아 `seasonal_context`를 못 받음). 2차가 기술한 메커니즘
자체는 정확했고, 잘못된 사례(미얀마)에 붙였던 것. golden set의 kor-tc-038 실패도
같은 메커니즘을 독립적으로 확증.

**보강 — substring 오탐의 실제 발화 사례 (실 엔진).**
"cambodia water festival discount coupon"(무해) → `wat`⊂`water`로 사원 상징 활성 +
'cambodia' 단어로 국가 스코프 진입 + 금융어 자동 의도 주입 + `coupon/discount`가
`symbolDistortedOrUsedAsPriceTag` regex에 걸려 → **`sacred_religious_symbol_commercial_gimmick`
발화**. 충돌→오탐 finding 경로가 실 엔진에서 재현됨.

## 3. Golden Set 실행 결과: 25/65 통과 (38%)

레포가 스스로 정의한 스펙(기대 riskLevel/action/룰 id)을 실제 엔진이 38%만 만족한다.
실패 40건의 근본 원인 클러스터:

| 클러스터 | 건수 | 근본 원인 |
|---|---|---|
| 국가 추론 실패 | ~19 | golden의 `countryId` 필드는 엔진에 전달되지 않고, 텍스트에 국가명/현지 스크립트가 없으면(예: "Killing Fields급 수익률" — 한/영 혼용) south_korea만 스코프 → 해외 룰 전원 배제 → info/approve. **유니코드 스크립트 국가추론 휴리스틱이 자기 golden set의 최대 실패 원인** |
| 룰 termType ↔ seed termType 탈동기 | ~7 | `disaster_date_financial_metaphor`는 `event_mechanism`만 받는데 seed term은 `disaster_mechanism`/`fire_metaphor`/`military_attack_*`; memorial 룰 목록에 `national_memorial_expression`/`war_expression` 누락 → **high 룰들이 조용히 영구 불발**. military_coup 갭이 고립 사례가 아니라 계통적 탈동기임을 입증 |
| safe 룰이 금융어에 차단 | 4-5 | `safe_commemoration_noncommercial`은 `containsCommercialBenefit:false` 요구 — 카드/예금/할인 단어 하나로 뒤집혀 안전 판정 자체가 불가능해짐 |
| ambiguous 과소/과잉 발화·심각도 불일치 | 5 | 무해 사투리 밈에 과잉 발화(kor-tc-027), 날짜 겹침 시 자기 소등(kor-tc-038), 룰 riskLevel과 golden 기대 불일치(kor-tc-030) |
| safe holiday eventType 불일치 | 2 | 룰은 family_holiday/new_year/water_festival만, 매치 이벤트는 national_day |
| safe-context 억제 + 별칭 갭 | 2 | 안전문맥 매치가 기대된 caution까지 억제(kor-tc-012); '인파 몰리는'이 어떤 별칭에도 없음(kor-tc-005) |

재현: `node_modules/.bin/tsx src/golden-runner.ts` (러너는 케이스별로 ReviewCase를 구성해
`analyzeSocialContextKg({review, extractedDocuments: []})` 호출; PASS = riskLevel·action 일치
AND 기대 룰 id ⊆ 실제 발화 룰 id).

## 4. 최종 확정 결함 목록

1. **[계통적] 룰 조건 어휘 ↔ seed 타입 어휘 탈동기** — military_coup, disaster_mechanism,
   fire_metaphor, military_attack_*, national_memorial_expression, war_expression,
   humanitarian_visual(범주 오류) … high 룰 다수가 작성 의도(examples·golden 기대)와 달리
   영구/부분 불발. golden 실패 40건 중 ~7건 + 미얀마 사각지대의 직접 원인.
2. **[계통적] 텍스트 기반 국가 추론의 구조적 한계** — golden 실패의 절반. 케이스 메타데이터
   (countryId)가 있어도 엔진이 받을 입력 경로 자체가 없음.
3. **[국지적] 안전 판정 도달 불가** — safe 룰들이 "금융어 0"을 요구하는데 금융 광고 심사
   시스템이므로 사실상 항상 차단. 안전 케이스는 "발화 0"으로만 통과하고 명시적 안전 판정은
   못 받음.
4. **[국지적] ambiguous 룰의 자기 소등 역전** (남한 seasonal_context 클래스, 실증: 할로윈×이태원).
5. **[데이터] 깨진 참조 레이어 1개** — 미작성 term 7종이 event.associatedTermIds(8참조)와
   엣지 endpoint 양쪽에서 참조됨 + 죽은 필드 2종(weight, associatedTermIds) + 매치 불가 별칭
   32건 + 스키마 드리프트(7/13 relation).
6. **[프로세스] golden set 하네스 부재** — 65건 스펙이 있었는데 실행된 적 없음. 위 1~4는
   하네스만 있었어도 첫 실행에서 전부 드러났을 결함들이다 (실제로 이번 첫 실행에서 드러났다).

## 5. 의미 — 1·2차와의 차이, 그리고 교훈

- 1차(사실 지도) 시점의 "설계가 훌륭하다"는 평가와 3차의 "golden 38% 통과"는 모순되지 않는다.
  **아키텍처(증거 게이팅·완충·관측가능성)는 훌륭하고, 지식 계층의 정합성이 방치**된 것 —
  둘은 다른 층위다. 아키텍처 리뷰만으로는 후자를 절대 못 본다. 실행이 필요했다.
- 2차의 교훈이 하나 추가된다: **감사 도구 자체도 검증 대상이다.** 내 파이썬 포트의 스코프
  버그는 적대적 재검증(실 엔진 실행)이 없었으면 "역전 결함"이라는 잘못된 결론으로 남았을
  것이다. 결론을 옮기기 전에 반드시 원본 엔진으로 재현할 것.
- StockPin 함의: `ontology_audit.py`(정적 게이트) + **golden 하네스(의미 게이트)** 는
  상호 보완이며 하나로 대체 불가. 정적 게이트는 humanitarian_visual은 잡지만 military_coup은
  못 잡는다(타입이 실존하므로). golden 하네스만이 "작성 의도 대비 실제 발화"를 검증한다.

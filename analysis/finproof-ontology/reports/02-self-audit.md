# FinProof 온톨로지·KG 자체 감사 (2차)

1차 보고서(01-repo-analysis.md)가 "무엇이 있는가"의 지도였다면, 2차는
**"선언된 지식이 실제로 시스템을 구속하는가"**를 실행 가능한 검사로 측정한 감사다.
모든 수치는 직접 실행한 스크립트 산출(참조 무결성 전수검사, 룰↔엔진 어휘 diff,
매처 충돌 시뮬레이션, 20개 룰 발화 시뮬레이션, 필드별 소비자 grep).

원칙: **코드가 소비하지 않는 지식은 온톨로지가 아니라 문서다.**

## 스코어카드

| 축 | 검사 방법 | 판정 |
|---|---|---|
| A1 개념화 | 엔티티/관계/통제어휘 선정 적합성 | 강 |
| A2 형식화(스키마 구속력) | 선언 스키마의 코드 구속 실측 | 약 |
| A3 접지(텍스트→개념) | 매처 충실 복제 후 무해 텍스트 투입 | 중~약 |
| A4 추론(개념→결론) | 20룰 시뮬레이션 + 어휘 커버리지 매트릭스 | 중 (결함 2건) |
| A5 계보(출처·버전) | 필드별 소비자 추적 | 중 |
| A6 소비 경계(결정↔LLM) | 게이팅 코드 확인 | 강 |
| A7 수명주기·거버넌스 | 죽은 필드/하네스/드리프트 탐지 | 약 |
| A8 관측가능성 | trace 방출→영속→시각화 경로 | 강 |

## 신규 발견 (1차에 없던 것)

1. **룰↔엔진 조건 어휘 완전 동기화 (긍정)** — 룰이 쓰는 25개 조건 키 전부 엔진이 구현,
   데드 룰 0. 단 검증 장치가 없어 규율로 유지되는 상태. `conditionMatches`는 모르는 키를
   조용히 무시하고, 전부 미지 키면 `checks.length > 0` 가드로 룰이 무음 영구 비활성
   (engine.ts:562).

2. **날짜 역전 결함 (risk inversion)** — "미얀마 쿠데타 은유 + 금융홍보" 광고:
   - 평시 게시 → `ambiguous_term_requires_human_review` 발화 (caution/hold)
   - **쿠데타 기념일(02-01) 윈도 내 게시 → 발화 룰 0개**
   원인: ① ambiguous 룰이 `dateMatchesSensitiveEvent: false` 조건으로 자기 소등,
   ② 인수인계 받아야 할 high 룰 `country_sensitive_date_trauma_metaphor_finance_promo`의
   termType 목록(genocide_memory, war_harm, political_memory_symbol, state_violence,
   humanitarian_visual)에 `military_coup` 누락. 이 룰의 자체 examples가 "2/1 Coup 금리"를
   명시하므로 작성 의도와 실제 조건이 모순.

   > ⚠️ **3차 검증 정정** (03-golden-set-and-verification.md): 이 시뮬레이션의 파이썬 포트에
   > 룰별 국가 스코프 버그가 있었다. 실제 엔진 실행 결과 미얀마 케이스는 **평시에도 발화 0**
   > (ambiguous 룰은 south_korea 스코프라 미얀마 term이 걸러짐) — 즉 "역전"이 아니라
   > **모든 날짜에 걸친 균일한 사각지대**(false negative)다. military_coup 누락(②)은 그대로
   > 유효하며 사각지대의 직접 원인. "역전" 메커니즘(①) 자체는 실재하되 남한 케이스에서
   > 발생한다: 할로윈(seasonal_context)×이태원(10-29) — 평시 caution/hold, 참사 당일 발화 0.

3. **범주 오류로 죽은 분기** — 위 목록의 `humanitarian_visual`은 termType이 아니라
   symbolType으로만 존재(1건). `containsSensitiveTermTypeAny`는 term.termType만 검사
   (engine.ts:342-344, 411-421) → 해당 OR 분기 영구 불발. 대조:
   `colonial_sensitive_symbol`은 term/symbol 양쪽을 검사하는 `containsVisualOrTextTermType`
   키로 참조되어 정상 동작 — 같은 실수를 한 룰은 살고 다른 룰은 죽는, 검증 부재의 전형.

4. **매처의 실증된 균열** (엔진 로직 파이썬 충실 복제로 시뮬레이션):
   - 영구 매치 불가 별칭 32건: 정규화 후 길이<2 컷(`includesAlias` L90)으로
     `용`/`龙`(chn-symbol-dragon), `설`(vnm-term-tet), `빚`, `불`, 빈 문자열 3건 등이
     작성돼 있어도 절대 발화 불가.
   - substring 충돌 실증 3건: `coffee`⊃`fee`(금융어 2건+의도 자동주입),
     `Myanmar remittance coupon`⊃`coup`(**쿠데타 사건 노드 활성** → caution/hold 오탐),
     `water`⊃`wat`(사원 상징 활성).
   - 완충 확인: 국가 스코프 + hold-중심 룰 설계가 오탐을 "오판정"이 아닌
     "검토 비용"으로 변환. 단 금융홍보어는 countryId가 없어 전 국가 무조건 통과.

5. **과잉 타입 시스템** — termType 80종 중 룰이 참조하는 것 16종(80% 미소비),
   symbolType 41종 중 27종 미참조, eventType 67종 중 62종 미참조.
   미참조 타입의 매치는 전부 `containsAmbiguousSensitiveTerm`(매치 존재 여부만 보는
   단일 밸브)로 수렴 — 분류의 정교함을 추론 계층이 쓰지 않음.

6. **죽은 지식 축적** —
   - `edge.weight`: 546개 엣지에 7단계(0.6~1.0) 정성 큐레이션됐지만 소비자 0 (뷰어 표시뿐)
   - `events.associatedTermIds`: 타입 선언 외 소비자 0인 죽은 필드 + dangling 참조 8건
   - 유령 virtual 노드 7개: dangling id들이 엣지 endpoint로 쓰여 시각화에
     별칭 없는(=영구 매치 불가) 가짜 SensitiveTerm 노드 생성
   - golden set 65건(`social-context-test-cases.json`): 기대 리스크/액션/룰까지 갖춘
     실행 가능한 스펙인데 **실행 하네스 0**

## 종합 판정

FinProof의 "온톨로지"는 그래프 온톨로지가 아니라 **타입드 컴플라이언스 렉시콘 + 룰베이스**이고,
그래프(546 엣지·가중치·kg-schema)는 판단 기관이 아니라 **전시용 배기(exhaust)**다.
실제 판단은 [별칭 substring 접지] × [레코드 역참조] × [조건 DSL 20룰] × [hold-중심 완충]으로
돌아가며, 파이프 양끝(증거 게이팅 A6, 관측가능성 A8)이 진짜 기여, 가운데(선언 지식↔소비 코드)의
무결성 게이트 부재가 진짜 약점이다. 오늘은 규율로 버티지만 시드가 커지는 순간 깨지는 구조.

## 이식할 교훈 (기존 결정에 추가)

1. **어휘 커버리지 매트릭스를 CI로** — [룰 참조 타입]↔[seed 실존 타입]↔[엔진 구현 키]
   3자 diff가 비면 fail (humanitarian_visual/military_coup 류 결함 전멸)
2. **golden set에는 반드시 하네스** — 실행되지 않는 golden set은 지식이 아니라 장식
3. **매처의 침묵 폐기 금지** — 길이 컷/정규화로 별칭이 버려지면 로드타임 경고
4. **부정 조건(`X: false`)의 자기 소등 패턴 감사** — 소등되는 케이스를 받는 상위 룰과
   반드시 쌍으로 존재해야 함 (인수인계 없는 소등 = 역전 결함)

→ 1·3·일부 2·4는 `../toolkit/ontology_audit.py`로 자동화됨. 2의 실행 하네스와
4의 의미 검증은 3차(03-golden-set-and-verification.md)에서 실제 엔진 실행으로 다룸.

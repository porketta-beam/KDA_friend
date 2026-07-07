# FinProof 온톨로지 구현 분석 보고서

분석 방법: 레포 전체를 클론하여 13개 서브에이전트(deep-read 6: Opus 4.8×3 + Sonnet 5×3, 적대적 검증 6: Opus 4.8, 완결성 비판 1: Opus 4.8)로 분석. 80개 핵심 주장 중 76 confirmed / 4 partial / 0 wrong. 핵심 파일(엔진·그래프빌더·로더·파이프라인 연결부·데이터 자산)은 메인 세션(Fable)이 전량 직접 재독하여 교차검증함.

---

## 1. Executive Summary

**이 레포에서 "온톨로지"는 학술적 의미(RDF/OWL/트리플스토어)가 아니라, 사람이 큐레이션한 JSON seed 데이터셋 + TypeScript 타입 스키마 + 완전 결정적(deterministic) 매칭·룰 엔진의 3층 구조를 가리키는 내부 용어다.** 영어 "ontology"는 소스 전체에서 0회 등장하고, 한국어 "온톨로지"는 시각화 뷰어 UI 문구 2곳(`public/social-kg-live/`)과 seed 데이터 README 1곳(`data/social-context/global-merged/docs/multicountry_README.md:7` — "온톨로지 기반 Knowledge Graph seed data")에만 등장한다.

핵심 발견 5가지:

1. **KG 흐름에 LLM이 전혀 없다.** 노드 매칭, 룰 평가, 리스크 산정, finding 생성까지 전부 순수 함수다. LLM은 KG의 *출력을 소비하는 쪽*(서브에이전트 프롬프트의 증거로 주입)에만 존재한다.
2. **엣지 546개는 100% 수작업 큐레이션**(`social-kg-edges.json`)이고, 코드가 합성하는 것은 엣지가 아니라 *노드*(엣지 endpoint 중 authored 노드가 없는 것들을 virtual node로 합성)다. 단, 런타임 trace용 동적 엣지(`hasSensitiveDate`)가 시각화 목적으로만 생성된다.
3. **역설적으로, 룰 평가는 546개 엣지를 거의 안 쓴다.** 실제 추론은 레코드 안에 내장된 역참조(`associatedEventIds`)와 조건 DSL(`social-risk-rules.json`의 `conditions`)로 이뤄진다. 엣지 파일은 사실상 시각화(`/social-kg-live`)와 stakeholder trace 전용이다. "그래프"는 표현 계층이고, "온톨로지"의 실질은 **타입드 레코드 + 크로스레퍼런스 + 룰 DSL**이다.
4. **환각 통제의 핵심은 방향성이다**: 결정적 엔진이 증거(evidence candidate)를 만들고 → LLM이 그 id만 인용할 수 있으며 → `social_context_risk` 에이전트의 출력은 KG 증거 인용이 없으면 통째로 폐기된다(`review-subagents.ts:346-348`). 그 위에 CoVe(Chain-of-Verification) 하이브리드 재검증이 얹힌다.
5. **비판 에이전트가 발견한 놓치기 쉬운 사실**: `src/domain/social-context.ts`에 JSON KG와 별개인 **제2의 하드코딩 taxonomy**(문서 분류 regex 13종)가 있고 프로덕션 5곳에서 load-bearing하게 쓰인다. 또한 KG 데이터셋 버전(`kg-metadata.json`의 `2026-07-04`)은 데모 API에만 노출되고 **영속화되는 Evidence 행에는 전파되지 않는다**(감사 추적 공백).

---

## 2. Ontology Structure (분석 질문 1, 2)

### 2-1. "온톨로지"의 실체 = Social-Context Knowledge Graph

3층 구조:

```
[데이터층] data/social-context/global-merged/     ← 사람이 큐레이션한 JSON seed (엔티티·엣지·룰·안전문맥·선례·출처)
[타입층]  src/domain/social-context-kg.ts          ← 11개 컬렉션의 TS 타입 = 사실상의 스키마 (203줄)
[엔진층]  src/server/analysis/social-context-kg-{loader,graph,engine}.ts
           loader(33줄): JSON 정적 import + 메모이즈
           graph(305줄): 시각화용 {nodes, edges, stats} 순수 변환
           engine(898줄): 매칭 + 룰 평가 + finding 생성 (런타임 본체)
```

### 2-2. 스키마는 이중으로 정의되어 있다

- **선언적 스키마**: `data/.../combined/kg-schema.json` — `entityTypes` 9종(sensitive_event, sensitive_term, financial_promo_term, derogatory_slang, visual_symbol, campaign_intent, stakeholder, region, date), `relationTypes` 7종, `riskRuleFields`, `matchOutputShape`(riskLevel `info|caution|high`, suggestedAction `approve|change_request|hold`).
- **실질 스키마**: `src/domain/social-context-kg.ts`의 타입들(`SocialContextKgSeed`, `SocialContextSensitiveEvent`, `SocialContextKgEdge`, `SocialContextRiskRule` 등). 로더가 JSON을 이 타입으로 캐스팅한다.

**중요한 드리프트(검증 확정)**: `kg-schema.json`은 relationTypes를 7종만 선언하지만 실제 `social-kg-edges.json`에는 13종의 relation이 존재한다. 미선언 6종: `associatedSymbol`(49), `hasDerogatoryRiskTerm`(11), `hasSensitiveDate`(23), `isFinancialPromoTermFor`(40), `symbolOfEvent`(53), `termOfEvent`(64). **kg-schema.json은 런타임 어디서도 검증에 사용되지 않는다** — 로더는 이 파일을 import조차 하지 않고, 데모 그래프 API가 payload에 그대로 실어 보낼 뿐이다(`graph/route.ts:5,18`). 또 `riskRuleFields`는 `name`을 선언하지만 실제 룰 레코드는 `nameKo`를 쓰고 `countryIds`/`examples`는 스키마에 없다.

### 2-3. 통제 어휘(controlled vocabulary)

`kg-metadata.json`이 `riskLevels: [info,caution,high]`, `suggestedActions: [approve,change_request,hold]`, 운영 원칙("단일 키워드만으로 high를 만들지 않는다", "high/caution은 hold로 보내 Human-in-the-loop") 을 선언하고, 코드 쪽 대응물은 `src/server/analysis/risk-policy.ts`(모델이 뱉는 `reject_recommended`→`high` 등 alias 정규화 맵)와 `src/domain/types.ts`의 `RiskLevel` 타입이다.

---

## 3. Ontology Data Assets (분석 질문 3)

전부 `data/social-context/global-merged/` 아래. 카운트는 jq로 직접 검증(README 표와 정확히 일치).

| 파일 (combined/) | 건수 | 내용 | 대표 레코드 구조 |
|---|---|---|---|
| `sensitive-events.json` | 37 (그중 south_korea 14) | 민감 사건 노드 | `{id: "khm-khmer-rouge-genocide", countryId, nameKo/En/Local, aliases[], dates["MM-DD"], dateWindowDays, eventType[], sensitivityLevel, stakeholderGroups[], associatedTermIds[], associatedSymbolIds[], sourceRefs[]}` |
| `sensitive-event-terms.json` | 97 | 민감 용어 노드 | `{id, countryId, labelKo/En/Local, aliases[], termType, associatedEventIds[], unsafeContexts[], safeContexts[], sourceRefs[]}` |
| `sensitive-symbols-visual.json` | 51 | 시각 상징 노드 | 용어와 동형 + `symbolType` |
| `social-kg-edges.json` | **546** | 큐레이션 엣지 | `{from, relation, to, weight, countryId, note}` — 13종 relation |
| `social-risk-rules.json` | 20 | 룰 DSL | `{id, nameKo, countryIds[], conditions{...}, riskLevel, suggestedAction, rationaleTemplate, examples[]}` |
| `safe-contexts.json` | 22 | 오탐 억제 문맥 | `{id, countryId, text, expectedRisk, reason}` |
| `financial-promo-terms.json` | 20 | 금융 홍보 용어 | 다국어 alias를 한 레코드의 `aliases[]`에 병합(한/영/베/크메르/버마/중/태) |
| `campaign-intents.json` | 7 | 캠페인 의도 | `{id, labelKo, aliases[], keywords[], commercialityWeight}` |
| `prior-controversy-cases.json` | 10 | 과거 논란 선례 | `{id, title, triggerTerms[], riskPatternIds[](룰 id 참조), lesson}` |
| `countries.json` | 6 | 국가 노드 | kr + 캄보디아/베트남/미얀마/중국/태국 |
| `sources.json` | — | 출처 레지스트리 | 레코드의 `sourceRefs[]`가 여기 키로 전부 해소됨(검증 확정) |
| `kg-schema.json` / `kg-metadata.json` | — | 선언 스키마 / 데이터셋 버전·통제어휘·운영원칙 | version `2026-07-04`, datasetId `finproof-global-social-context-kg-merged` |
| by-country/south-korea/`derogatory-social-slang.json` | 11 | 한국 한정 멸칭·밈 | `{id: "slur-hongeo", surfaceForms[], category, targetGroups[], normalMeanings[], highRiskWhen[], safeContextHints[], defaultRisk, defaultAction}` |

특징:
- **Provenance가 1급 시민**: 노드 레코드마다 `sourceRefs[]` → `sources.json` 키. (단 엣지에는 per-edge provenance 없음 — `weight`와 `note`뿐.)
- **다국어 alias는 별도 사전이 아니라 레코드 내장**(`aliases`, `labelKo/En/Local`, `surfaceForms`).
- `prisma/seed.ts`는 KG와 무관(affiliate/리뷰케이스 데모 시딩). KG는 **DB에 저장되지 않고** 빌드타임 정적 import로 번들되어 메모리에 산다.
- README가 언급하는 `legacy-korea-original/` 디렉터리는 **실제로 존재하지 않음**(stale 문서, 직접 확인).

---

## 4. Node Extraction Flow (분석 질문 4)

"노드 생성"은 이 레포에서 **두 가지 별개의 의미**를 가지며, 이를 구분하는 것이 이 분석의 핵심이다.

### 4-A. 그래프 자료구조로서의 노드 (시각화 전용 경로)

`buildSocialContextGraph(seed)` (`social-context-kg-graph.ts:84-305`) — 순수 변환, 유일한 비테스트 호출자는 데모 API `src/app/api/v1/social-context-kg/graph/route.ts:14`.

1. **Authored 노드**: seed 7개 컬렉션을 순회하며 1:1 생성 — countries→`Country`(L97), sensitiveEvents→`SensitiveEvent`(L116), sensitiveEventTerms→`SensitiveTerm`(L137), sensitiveSymbolsVisual→`SensitiveSymbol`(L154), financialPromoTerms→`FinancialPromoTerm`(L174), campaignIntents→`Concept`(L191), derogatorySocialSlang→`SensitiveTerm`(L208). 노드 id = seed 레코드의 `id` 필드 그대로.
2. **Virtual(합성) 노드**: L238-259 — 546개 엣지의 endpoint 중 authored 노드가 없는 id에 대해 노드를 합성. 타입은 **id 문자열 prefix로 추론**(`inferVirtualType` L58-65: `date-`→Date, `stakeholder-`→Stakeholder, `region-`→Region, `target-`→TargetGroup, `term-`→SensitiveTerm, 그 외→Concept), `virtual: true` 마킹. 즉 stakeholder/region/date 엔티티는 **엣지 파일에만 id로 존재하고 노드 파일이 없다** — 엣지가 노드를 암묵 정의하는 구조.

### 4-B. 런타임 "노드 활성화" (프로덕션 분석 경로) — 가장 중요

`matchContext()` (`social-context-kg-engine.ts:688-761`)가 심사 대상 텍스트에서 노드를 활성화한다. 입력 텍스트는 `reviewText()`(L101-113)가 ReviewCase 필드(title, promotionalCopy, productDescription, disclosure, productType, channelType) + OCR 추출 문서 전체를 이어붙여 `normalizeText()`(L55-57: NFC 정규화 + lowercase + 공백 축약) 한 단일 블롭.

활성화 단계(정확히 이 순서로, 각 단계가 `onTrace` 이벤트 방출):

| 순서 | phase | 매칭 규칙 | 함수 (engine.ts) |
|---|---|---|---|
| 1 | country | `south_korea` 무조건 포함 + 국가명 alias 히트 + **유니코드 스크립트 범위 휴리스틱**(크메르 U+1780-17FF→cambodia, 버마→myanmar, 태국→thailand, CJK→china, 베트남 성조문자→vietnam) | `inferTargetCountryIds` L298-330 |
| 2 | date | `plannedPublishDate`의 MM-DD를 각 이벤트의 `dates[]`와 **연중 순환 거리**로 비교, `dateWindowDays` 이내면 매치 | `dateMatchesFor`/`distanceDays` L154-194 |
| 3-7 | term/symbol/financial/campaign/slang | **substring containment**: alias를 NFC+lowercase 정규화 후 길이≥2이면 `text.includes(alias)`. regex·임베딩·형태소분석 전무 | `includesAlias` L87-95, `matchedTerms` 등 L196-257 |
| 8 | safe_context | seed 22건 매칭 + **합성**: 매치된 term의 `safeContexts[]`·slang의 `safeContextHints[]`에서 `term-safe-*`/`slang-safe-*` id로 pseudo-노드 생성 | `matchedSafeContexts` L220-253 |
| 9 | event | 3경로 합집합: ①이벤트명 alias 직접 히트 ②date 매치의 이벤트 ③매치된 term/symbol의 `associatedEventIds` 역참조 | `matchedEvents` L269-285 |
| 10 | stakeholder | 매치된 이벤트에서 나가는 `affectsStakeholder`/`targetsGroup` 엣지 필터(**룰 평가에 영향 없음, trace 전용**) | L733-744 |

추가 합성 활성화: 금융 홍보 용어가 매치됐는데 `financial_product_ad` 의도가 없으면 **자동 주입**(`campaignIntentsWithInferredFinancialAd` L674-686). 슬랭은 countryIds에 south_korea가 있을 때만 고려(L703).

모든 활성화 단계는 국가 스코프 필터(`countryScoped` L287-289: `item.countryId`가 없거나 추론된 국가에 포함)를 통과해야 한다.

---

## 5. Edge Extraction Flow (분석 질문 5)

질문에 직접 답하면: **seed-curated가 본체이고, rule 기반도 co-mention 기반도 아니며, 동적 생성은 trace 표시용으로만 존재한다.**

| 경로 | 생성 위치 | 성격 |
|---|---|---|
| ① 큐레이션 엣지 546개 | `social-kg-edges.json` → `buildSocialContextGraph` L227-235에서 1:1 매핑, id는 위치 기반 `edge-${index+1}` | 정적. 사람이 작성. 13종 relation |
| ② 코드 합성 엣지 | **없음** (그래프 빌더는 엣지를 합성하지 않고 virtual *노드*만 합성) | — |
| ③ 런타임 동적 엣지 | 엔진이 trace로만 방출: date 매치 시 `{from: event.id, relation: "hasSensitiveDate", to: "date-MM-DD"}`(L708-713), stakeholder 엣지는 seed 엣지 필터(L733-744) | `AnalysisEvent.payload` JSON으로 영속화(파이프라인 L2046-2055), 시각화 뷰어가 폴링. **매칭 결과에 무영향** |

**구조적 함의(중요)**: 룰 평가가 그래프 순회를 하지 않는다. `conditionMatches`(L371-563)는 활성화된 노드 집합(terms/symbols/events/financialTerms/intents/slang/safeContexts/dateMatches)에 대한 술어 검사이고, 이벤트 연결은 엣지가 아니라 레코드 내장 `associatedEventIds`로 해소된다. 즉 **546개 엣지 중 룰 평가에 닿는 것은 stakeholder 2종 relation의 trace뿐**이며, 엣지 파일의 실용도는 시각화·설명가능성(matchedPath 서사)에 있다. "경로 탐색하는 그래프 추론"을 기대하고 이 레포를 참고하면 오해하게 되는 지점이다.

### 룰 평가 → finding 변환 (모두 결정적)

1. `analyzeSocialContextKg`(L785-805): 20개 룰 각각 `conditionMatches` 평가. 룰은 `countryIds` 스코프 검사 → **safe-context 억제**(safe context 매치 존재 + 룰이 info가 아니고 + 룰 자신이 safe-context 조건을 검사하지 않으면 룰 탈락, L397-399) → `conditions`의 인식되는 키(~25종: `dateMatchesSensitiveEvent`, `containsSensitiveTermTypeAny`, `containsFinancialPromoTerm`, `campaignIntentAnyOf`, `containsDerogatorySlangCategoryAnyOf`…)별 boolean을 만들어 **전부 AND**(`checks.every(Boolean)`, L562).
2. `dedupeRuleMatches`(L763-783): 룰 id별 최고 리스크/신뢰도만 유지, 리스크 우선순위→confidence 순 정렬.
3. `ruleMatch`(L641-672): 매치 객체 생성. confidence는 **고정 상수 룩업**(high .93/caution .84/info .74, term·symbol 매치 시 최소 .82 — L569-571,670). `matchedPath`(L612-629)가 "게시 예정일 → 민감 날짜 → 이벤트 → 용어 → 룰 id" 형태의 사람이 읽을 수 있는 탐지 경로를 조립.
4. `socialContextKgEvidenceCandidate`(L807-832): 매치를 RAG 증거 후보로 변환(`sourceType: "internal_policy"`, `documentId: "social-context-kg:{ruleId}"`).
5. `socialContextKgAgentFinding`(L861-884): AgentFinding으로 변환(`agent: "social_context_risk"`, `rawModelOutput`은 LLM 출력이 아니라 룰 id/경로의 JSON.stringify).

---

## 6. Tool / Pipeline Architecture (분석 질문 6, 7)

### 6-1. 관심사 분리 (질문 6의 답)

| 역할 | 파일 | 비고 |
|---|---|---|
| loader | `social-context-kg-loader.ts` | 정적 import 11개 + `??=` 메모이즈. 변환 없음 |
| matcher | `social-context-kg-engine.ts`의 `matchContext` + `includesAlias` | substring 기반, 국가 스코프 |
| rule engine | 같은 파일 `conditionMatches`/`analyzeSocialContextKg` | 조건 키 인터프리터 하드코딩 |
| graph transform | `social-context-kg-graph.ts` `buildSocialContextGraph` | 시각화 전용 |
| serializer | `api/v1/social-context-kg/graph/route.ts` | 파라미터 없는 GET, 전체 그래프+메타 반환. seed는 캐시, 그래프는 요청마다 재계산 |
| finding 변환 | engine의 `socialContextKg{EvidenceCandidate,AgentFinding,Artifacts}` | 파이프라인 어댑터 |

### 6-2. 전체 분석 파이프라인 (`createReviewAnalysisPipeline().run()`, `review-analysis-pipeline.ts` ~L1939, worker: `analysis-worker.ts:58`)

| # | 단계 | 결정적/LLM |
|---|---|---|
| 1 | 소스 서빙 가드 → OCR(`defaultOcrProvider`: hybrid/python/gemini/openai/deterministic) ∥ RAG prefetch | 혼합 |
| 2 | 문서 정제(`sanitizeExtractedDocument`) | 결정적 |
| 3 | 질의 확장 `expandComplianceQuery` | LLM(실패 시 빈 문자열) |
| 4 | RAG retrieve(렉시컬 overlapScore + DB 검색 + 선택적 임베딩) → rerank(기본 결정적, HTTP/Cohere 폴백) → `selectEvidenceCandidates` | 혼합 |
| 5 | **`socialContextKgArtifacts()` (L2039) — KG 엔진** | **결정적** |
| 6 | KG 증거를 증거 풀에 병합(L2065), KG findings를 priorFindings로(L2102) | 결정적 |
| 7 | `segmentMultilingualDocuments` → `runMultilingualRiskTeam`(언어별 번역 에이전트 + 한국 규제 매핑 에이전트, 선택적 NLI) | 혼합 |
| 8 | `subAgentOrchestrator.run()`(L2113): 도메인 에이전트 5종 병렬 → 조건부 evidence_verification/case_search → main_compliance 통합 | LLM |
| 9 | `combineAgentFindings` → `runCoveEvidenceVerification`(L2128) → `dedupeConsolidatedSocialContextFindings`(L2141) | 혼합 |
| 10 | `judgeAbsoluteClaims`(L2166) → `buildAnalysisIssues`(L2171, issue-generation.ts:575 — 에이전트 finding 변환 + 결정적 룰 이슈 ocr_required/rate_claim/absolute_claim/missing_material 추가) → `issueToFinding` | 혼합 |
| 11 | `persistAnalysisOutputs`: artifacts(coveVerification 포함)를 `AnalysisJob.artifacts` Json 컬럼에 저장(prisma-review-store.ts:2210, 직접 확인), findings→`tx.reviewIssue.create`(~L2217) | 결정적 |

### 6-3. Tool architecture (질문 7의 답)

**adapter + typed object + deterministic pipeline 구조가 맞다**, 단 한 가지 결함이 있다:

- `ModelProvider`는 `GenerateTextInput → GenerateTextResult` 타입드 어댑터(`model-provider.ts:259`), provider는 모델명 prefix로 결정(`claude-*`→Anthropic, `HCX-*`→HyperCLOVA, 그 외 OpenAI — `model-router.ts:98-110`).
- `model-router.ts`가 작업별 라우팅: FAST_REVIEW_MODEL=`claude-sonnet-4-6`(main), FAST_DOMAIN_MODEL=`claude-haiku-4-5`(도메인 에이전트), default/escalation=`claude-sonnet-5`, highest_precision=`claude-opus-4-8`, internal_policy=HyperCLOVA X HCX-007 — 전부 env로 오버라이드 가능. 에스컬레이션 사다리(reviewer_requested/risk_level_high/agent_conflict)는 결정적.
- 모든 외부 의존(OCR, 임베딩, 리랭커, NLI, LLM)이 어댑터 + 결정적 폴백 쌍. 실패는 `input.fallback`(미리 계산된 결정적 문자열)로 강등 — **폴백이 "다른 모델"이 아니라 "결정적 값"**이라는 점이 특징.
- **결함**: LLM 호출은 raw prompt-in/string-out이다. `response_format`/json_schema/tool_choice를 쓰지 않고(검증 확정), 프롬프트 텍스트로 JSON을 요청한 뒤 `extractJson` + `normalizeFinding`의 필드별 수동 검증으로 방어한다. 재시도도 HyperCLOVA 어댑터에만 있다(429 지수 백오프 3회).

---

## 7. Hallucination-Control Mechanisms (분석 질문 8)

방어선이 겹겹이며, 전부 코드로 확인됨:

1. **결정적 엔진 → LLM 방향의 증거 주입**: KG가 만든 증거가 LLM 프롬프트에 들어가고, 그 역은 없다.
2. **증거 id 화이트리스트**: `normalizeEvidenceIds`(review-subagents.ts:255-265)가 모델이 인용한 id 중 실존하는 것만 통과. `social_context_risk` 에이전트는 더 엄격 — `normalizeSocialContextEvidenceIds`(L267-299)가 KG/사회맥락 증거 인용을 요구하고, **없으면 finding 자체를 폐기**(L346-348 `return undefined`).
3. **CoVe**(`cove-verification.ts`): `selectCoveMode`가 점수 게이팅(high +40, change_request +35, main +35, 저신뢰 +20, 약한 증거 +20, 추적불가 target +25; ≥35 & 자격 조건 시 LLM 검증, **상한 6건** `MAX_COVE_LLM_FINDINGS`), finding당 5문항(3개 결정적: target_trace/evidence_exists/source_authority, 2개 LLM: evidence_support/risk_action_support), verdict reducer는 **완전 결정적**(`buildFindingVerdict` L681-746: evidence_exists 실패→드롭, target_trace 실패→hold+high→caution 강등, 비지지→강등/hold), 비검증 finding은 confidence 0.68 캡 + 인용 증거를 LLM이 supported로 판정한 것만 남기도록 재작성. LLM 실패는 try/catch로 결정적-only 판정으로 강등. 전체 감사기록이 `artifacts.coveVerification`으로 DB에 저장.
4. **절대적 표현 판정**: 고재현 한국어 regex(누구나/무조건/100%/보장… issue-generation.ts:43, 후보 8개 캡) + LLM keep/drop + 모델 불능 시 lexical 폴백 — regex가 recall, LLM이 precision, 폴백이 가용성 담당.
5. **NLI 게이트**(선택): `FINPROOF_NLI_ENABLED`/`FINPROOF_NLI_URL` 시 HTTP NLI(entailment/neutral/contradiction, 라벨 mDeBERTa-v3-base-mnli-xnli)로 다국어 finding의 의미 보존 검사(contradiction≥0.5 등 결정적 임계).
6. **법령 grounding**: `assessLawCoverage`(law-coverage.ts:20-44)가 인용 법령명이 증거 풀의 law/internal_policy 항목 제목에 실제로 포함되는지 검사; 미커버 시에만 실 MCP 호출(`korean-law-mcp-client.ts` → korean-law-mcp.fly.dev, 리뷰어 챗 경로 한정).
7. **규제 품질 게이트 6종**(quality-gates.ts:71-132) — citation_coverage/schema_validation/contradiction_check/retrieval_regression/effective_date/rollback_ready. `gateStatus === "failed"`면 지식문서 활성화 차단(regulatory-knowledge-service.ts:361, 직접 확인) + `QualityGateResult` 테이블 영속화.
8. **전 과정 trace**: 모든 스테이지가 `emit()` → `AnalysisEvent`(seq/stage/event/payload) 행으로 저장 — KG의 노드 활성화 순서까지 재생 가능.

**공백(확인된 약점)**: 프롬프트 무버전(순수 상수 문자열), API 수준 구조화 출력 미사용, KG 버전이 Evidence 행에 미전파(§9), CoVe LLM 상한 6건 초과분은 결정적 검사만 받음.

---

## 8. Reusable Patterns — 도메인 비의존적 (분석 질문 9)

Reusability 표(C)에 요약하되, 특히 옮겨갈 가치가 큰 것:

1. **Seed JSON + TS 타입 + 정적 import 로더** 3점 세트: DB 없이 버전관리 가능한(git이 곧 이력) 온톨로지. 배포 = 코드 배포.
2. **레코드 내장 alias/다국어**: 별도 alias 사전 대신 엔티티가 자기 표면형을 소유 — matcher가 단순해짐.
3. **룰을 데이터로**(조건 DSL + `rationaleTemplate` + `examples`): 룰 추가가 JSON 편집(단, 조건 *키* 추가는 코드 — §9).
4. **Safe-context 억제 계층**: 오탐 완화를 positive 매칭과 분리된 데이터로 관리 + "safe context가 명시적 고위험 조합을 무조건 무력화하지 않는다"는 운영 원칙의 코드화(L397-399).
5. **결정적 엔진 → 증거 후보 → LLM 인용 강제 → 미인용 시 폐기**: 환각 통제의 핵심 아키텍처. 어떤 도메인이든 이식 가능.
6. **CoVe 하이브리드**(결정적 사전검사 + LLM 의미검사 + 결정적 reducer + 예산 캡 + 실패 시 결정적 강등).
7. **trace 이벤트 스트림**(phase별 nodeIds/edges → append-only 이벤트 테이블 → 라이브 시각화): 설명가능성 인프라.
8. **어댑터 + 결정적 폴백**: 외부 의존 전부에 대해 "실패 = 기능 축소, 파이프라인 정지 아님".
9. **Virtual node 합성**: 엣지 endpoint가 노드를 암묵 정의 — 시드 작성 비용 절감 기법(단 prefix 규약 필요).
10. **matchedPath 서사 생성**: 매치 결과를 사람이 읽는 탐지 경로 문자열로 조립해 finding에 동봉.

## 9. Non-Reusable / Domain-Bound Patterns (분석 질문 10)

1. **유니코드 스크립트 → 국가 추론**(engine L309-329): 5개 동남아/중화권 스크립트 하드코딩. 다른 도메인·다른 국가 세트에서 그대로 쓰면 안 됨.
2. **`south_korea` 하드코딩**: 기본 국가(L299), 슬랭 게이트(L703), 슬랭 노드의 countryId(graph L215).
3. **조건 키 인터프리터 하드코딩**: `conditionMatches`가 ~25개 키를 if-체인으로 해석. 새 조건 = 코드 수정. 일부 키는 사실상 스텁(`containsNoSacredMockery`는 무조건 true L528-530, `marketingMaterialHasMapOrFlag`는 지도/국기 단어 regex L532-535 — 이름이 약속하는 시각 분석이 아님).
4. **Substring 매칭의 언어 특성 의존**: 한국어는 교착어라 substring이 그럭저럭 작동하지만, 굴절어/짧은 alias에서 오탐·미탐 특성이 완전히 다름. `includesAlias`의 길이≥2 컷도 한국어 기준.
5. **MM-DD 연중 순환 거리**(연도 무시, 2024 고정 UTC 기준): 기일·기념일 도메인 특화. 절대 날짜가 중요한 도메인엔 부적합.
6. **고정 confidence 상수**(0.93/0.84/0.74/0.82/0.68 캡): 보정된 확률이 아니라 리스크 등급의 별칭. 그대로 이식하면 의미 없는 숫자.
7. **금융·사회맥락 룰 20종과 rationale 템플릿**: 도메인 그 자체.
8. **`edge-${index+1}` 위치 기반 엣지 id**: seed 순서가 바뀌면 id가 전부 바뀜 — 엣지 id를 외부에서 참조하는 순간 깨짐.
9. **kg-schema.json 미검증 관행**: 스키마 드리프트(7 vs 13 relation)가 이미 발생 — 재사용 시 로드타임 검증을 붙여야 함.
10. **규제 레이어의 1-엔트리 alias 사전**(`regulatory-title-aliases.ts`: `{"여신전문금융업법 (원문)": "여신전문금융업법"}` 단 1건 + 대시 휴리스틱): 사전이라기보다 핫픽스.

참고로 규제 지식 레이어(질문 3의 "제2 자산")는 **그래프/온톨로지가 아니라** RegulatorySource→RegulatorySnapshot→RegulatoryChangeSet→KnowledgeDocument(→자기참조 supersedesDocumentId)→EvidenceChunk의 **버전 체인 DAG**다. 조문 단위는 노드가 아니라 `EvidenceChunk.canonicalSectionKey/sectionNumber` 필드로만 존재한다.

---

## 10. Evidence Table

### A. Files table

| File | Role | Why it matters |
|---|---|---|
| `data/social-context/global-merged/combined/*.json` (13개) | 온톨로지 seed(노드·엣지·룰·안전문맥·선례·출처·스키마·메타) | 온톨로지의 실체. 전 카운트 jq 검증 |
| `data/.../by-country/south-korea/derogatory-social-slang.json` | 한국 한정 슬랭 11건 | 국가 스코프 분리 패턴의 유일한 실례 |
| `src/domain/social-context-kg.ts` | 11개 컬렉션 TS 타입 + Trace/RuleMatch 타입 | 실질 스키마(203줄) |
| `src/server/analysis/social-context-kg-loader.ts` | 정적 import + 메모이즈(33줄) | 로더 계층. kg-schema.json은 import 안 함 |
| `src/server/analysis/social-context-kg-graph.ts` | `buildSocialContextGraph` — {nodes,edges,stats} 변환 | 노드 생성 사이트 A. 시각화 전용(유일 호출자: graph route) |
| `src/server/analysis/social-context-kg-engine.ts` | 매칭+룰 엔진+finding 변환(898줄) | 노드 활성화·룰 평가의 본체. LLM 0 |
| `src/server/analysis/review-analysis-pipeline.ts` | 파이프라인 오케스트레이터(2183줄) | L2039 KG 호출, L2065/2102 병합, L2128 CoVe |
| `src/server/analysis/review-subagents.ts` | LLM 서브에이전트 오케스트레이터 | L267-348 KG-증거 게이팅(환각 통제 핵심) |
| `src/server/analysis/issue-generation.ts` | finding→ReviewIssue + 결정적 룰 이슈 | L370-388 `candidateToEvidence`(version 전파 지점), L308/359 사회맥락 증거 분리 라우팅 |
| `src/server/analysis/cove-verification.ts` | CoVe(873줄) | 검증 게이팅·5문항·결정적 reducer |
| `src/server/analysis/risk-policy.ts` | 리스크/액션 정규화 맵 | 모델 출력 → 통제어휘 강제 |
| `src/domain/social-context.ts` | **제2 taxonomy**: 문서 분류 regex 13종(`SOCIAL_CONTEXT_DOCUMENT_PATTERNS` L10-24) + `isSocialContextEvidence` L46-52 | 비판 에이전트 발견. 서브에이전트 증거 라우팅·이슈 생성·UI 배지 5곳에서 사용 |
| `src/server/ai/model-{router,provider}.ts` | 작업별 모델 라우팅 + 타입드 어댑터 | sonnet-4-6/haiku-4-5/sonnet-5/opus-4-8/HCX-007, 결정적 폴백 |
| `src/server/regulatory/*` | 규제 버전 체인(스냅샷·디프·품질게이트) | 온톨로지가 아닌 대조군. 게이트 failed→활성화 차단(service L361) |
| `src/app/api/v1/social-context-kg/graph/route.ts` | KG 직렬화 API(27줄, 파라미터 없음) | `buildSocialContextGraph` 유일 호출자. kg-metadata/schema 동봉 |
| `public/social-kg-live/{index.html,app.js}` | 시각화(외부 라이브러리 0, 수제 canvas force-layout) | trace 이벤트 폴링해 활성 노드 하이라이트. "온톨로지" 단어 등장처 |
| `prisma/schema.prisma` | AgentFinding/ReviewIssue/Evidence/EvidenceChunk/AnalysisEvent/QualityGateResult | KG 자체는 무영속, 결과·trace만 영속 |

### B. Node/Edge generation table

| Stage | Input | File/Function | Output | Deterministic or LLM |
|---|---|---|---|---|
| Seed 로드 | combined/*.json 11개 | loader `loadSocialContextKgSeed` L17-33 | `SocialContextKgSeed`(메모이즈) | Deterministic |
| Authored 노드 | seed 7 컬렉션 | graph `buildSocialContextGraph` L97-223 | Country/SensitiveEvent/SensitiveTerm/SensitiveSymbol/FinancialPromoTerm/Concept 노드 | Deterministic |
| 엣지 매핑 | `social-kg-edges.json` 546행 | graph L227-235 | GraphEdge(id=`edge-${i+1}`) | Deterministic (100% curated) |
| Virtual 노드 합성 | 엣지 endpoint − authored id | graph L238-259 (`inferVirtualType` L58-65) | Date/Stakeholder/Region/TargetGroup 등 virtual 노드 | Deterministic (prefix 규약) |
| 텍스트 정규화 | ReviewCase + OCR 문서 | engine `reviewText`/`normalizeText` L55-113 | 단일 정규화 블롭 | Deterministic |
| 국가 활성화 | 블롭 + countries | engine `inferTargetCountryIds` L298-330 | countryIds | Deterministic (스크립트 휴리스틱) |
| 날짜 매치 | plannedPublishDate + event.dates | engine `dateMatchesFor` L167-194 | DateMatch + trace 엣지 `hasSensitiveDate` | Deterministic |
| 용어·상징·금융·의도·슬랭 활성화 | 블롭 + alias | engine `matchedTerms` 등 L196-257 (`includesAlias` L87) | 활성 노드 집합 | Deterministic (substring) |
| Safe-context 활성화+합성 | 블롭 + seed + term/slang 힌트 | engine `matchedSafeContexts` L220-253 | SafeContext(합성 id `term-safe-*`) | Deterministic |
| 이벤트 도출 | alias + dateMatch + `associatedEventIds` | engine `matchedEvents` L269-285 | 활성 이벤트 | Deterministic (역참조) |
| 의도 주입 | financialTerms 존재 | engine L674-686 | `financial_product_ad` 자동 추가 | Deterministic |
| 룰 평가 | 활성 집합 + 룰 20 | engine `conditionMatches` L371-563, `analyzeSocialContextKg` L785 | RuleMatch(억제·dedupe·정렬 포함) | Deterministic |
| 증거·finding 변환 | RuleMatch | engine L807-898 | RagEvidenceCandidate + AgentFinding | Deterministic |
| 파이프라인 병합 | KG artifacts | pipeline L2039-2117 | 증거 풀 병합 + priorFindings | Deterministic |
| LLM 소비 | 병합 증거 + priorFindings | review-subagents `run` L942 (5 도메인 + main) | LLM AgentFindings (KG 증거 미인용 시 폐기 L346) | LLM (게이트는 Deterministic) |
| 재검증 | 전체 findings | cove-verification `runCoveEvidenceVerification` | 드롭/강등/확정 | Mixed |
| 영속화 | artifacts.findings | prisma-review-store L539-544→L2210-2217 | AnalysisJob.artifacts + ReviewIssue/Evidence 행 | Deterministic |
| Trace 영속화 | onTrace/emit 이벤트 | analysis-event-sink → `AnalysisEvent` | seq 있는 이벤트 행(뷰어 폴링) | Deterministic |

### C. Reusability table

| Pattern | Reusable? | Why | Caution |
|---|---|---|---|
| Seed JSON+TS타입+정적로더 | ✅ | git=버전관리, 무DB, 타입 안전 | 수만 노드 규모부터 번들 크기·시작 비용. kg-schema 로드타임 검증 추가 권장 |
| 레코드 내장 alias 다국어 | ✅ | matcher 단순화, 엔티티 자기완결 | alias 폭증 시 인덱스 필요 |
| 룰=데이터(조건 DSL) | ✅ | 룰 추가가 데이터 편집, rationale/examples 동봉 | 조건 **키**는 코드 하드코딩 — DSL 확장 경계 명확히 |
| Safe-context 억제 계층 | ✅ | 오탐 관리를 별도 데이터로, 무력화 방지 원칙 내장 | 억제 조건식(L397-399)은 도메인 정책 |
| 결정적 엔진→LLM 증거 인용 강제 | ✅✅ | 환각 통제의 구조적 해법 | 인용 게이팅 폐기 규칙은 에이전트별 설계 필요 |
| CoVe 하이브리드 재검증 | ✅ | 점수 게이팅+결정적 reducer+예산 캡 | 상한 6건 밖은 미검증 — 예산 정책 재설계 |
| Trace 이벤트→시각화 | ✅ | 설명가능성·디버깅·데모 인프라 | 이벤트 스키마는 도메인 phase에 결합 |
| 어댑터+결정적 폴백 | ✅ | 부분 실패 내성 | 폴백 품질 저하가 조용히 발생 — 모니터링 필요 |
| Virtual 노드 합성 | ⚠️ | 시드 작성 비용 절감 | id prefix 규약 필수, 오타가 유령 노드가 됨 |
| Substring matcher | ⚠️ | 한국어·긴 alias에서 실용적 | 언어 의존. 형태소/토큰 경계 없는 오탐 프로파일 |
| 유니코드 스크립트 국가추론 | ❌ | 이 국가 세트 전용 | 언어≠국가. 재사용 금지 |
| 고정 confidence 상수 | ❌ | 보정 안 된 등급 별칭 | 숫자를 신뢰도로 오독 위험 |
| MM-DD 순환 날짜 매칭 | ❌(도메인 밖) | 기일 도메인 특화 | 연도 무시 전제 확인 |
| `edge-${index}` id | ❌ | 순서 의존 | 외부 참조 시 안정 id로 교체 |
| 1-엔트리 alias 사전 | ❌ | 핫픽스이지 패턴 아님 | — |

### 미확인/한계 (추정하지 않고 명시)

- `FINPROOF_NLI_URL` 뒤의 실제 NLI 서빙 모델(코드엔 라벨만 존재) — 외부 인프라라 레포에서 확인 불가.
- `segmentMultilingualDocuments`의 언어 감지 내부 구현은 시그니처 수준만 확인.
- 프롬프트 전문(MAIN_COMPLIANCE_PROMPT 등)의 통합·중복제거 지시 문구는 오케스트레이션 코드/주석 기반으로 파악(프롬프트 원문 전량 정독은 안 함).
- README의 `legacy-korea-original/` 디렉터리는 **실존하지 않음을 확인**(stale 문서) — 이건 추정이 아니라 확정.
- kg-schema.json의 relationTypes를 검증하는 코드가 없다는 것은 grep 기준 확정이나, 레포 밖 오프라인 시드 생성 도구의 존재 여부는 알 수 없음.

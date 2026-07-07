# ontology_audit — seed 지식 ↔ 소비 코드 무결성 게이트

FinProof 레포 감사(2026-07)에서 실증된 검사들을 도메인 비의존 config로 일반화한 툴킷.
**원칙: 코드가 소비하지 않는 지식은 온톨로지가 아니라 문서다.**

## 왜 필요한가 (FinProof 실측 근거)

FinProof는 온톨로지 seed(JSON)와 소비 코드(TS 엔진) 사이에 검증 게이트가 하나도 없었고,
그 틈에서 아래가 실제로 자라 있었다 (전부 이 툴킷이 자동 탐지):

- dangling 참조 8건 (`events.associatedTermIds` → 미작성 term id)
- 범주 오류 1건 (`humanitarian_visual`은 symbolType인데 termType 검사 목록에 들어가 영구 불발 분기)
- 영구 매치 불가 별칭 32건 (정규화 후 길이<2 — 매처가 조용히 버림, 빈 문자열 3건 포함)
- substring 충돌 위험 별칭 59건 (`coup`⊂`coupon`, `fee`⊂`coffee`, `wat`⊂`water` 실증)
- 스키마 드리프트 (선언 relation 7종 vs 실사용 13종)
- 실행 하네스 없는 golden set 65건
- 룰이 참조하지 않는 타입: termType의 80%, symbolType의 66%, eventType의 93%

## 사용법

```bash
python3 ontology_audit.py --config config/finproof.json all
python3 ontology_audit.py --config config/finproof.json vocab aliases   # 일부만
python3 ontology_audit.py --config config/finproof.json all --warn-only # CI 경고 모드
```

종료코드 1 = FAIL 존재 (CI 게이트로 바로 사용 가능). 의존성: 파이썬 표준 라이브러리만.

## 검사 계열

| 검사 | 잡는 것 | FinProof에서 잡은 것 |
|---|---|---|
| `refs` | 엣지 endpoint·레코드 ref 필드의 dangling, 유령 virtual 노드 | dangling 8, 유령 term-* 7 |
| `vocab` | [룰 참조 타입]↔[seed 실존 타입]↔[엔진 구현 키] 3자 diff: 죽은 룰, 무시되는 키, 범주 오류, 미소비 타입 | humanitarian_visual 범주 오류, 미소비 termType 80% |
| `aliases` | 매치 불가 별칭(길이 컷), 충돌 위험 짧은 ASCII, 엔티티 간 공유 별칭 | 불가 32, 위험 59, 공유 161 |
| `schema` | 선언 스키마 vs 데이터 실사용 드리프트 | relation 7 vs 13 |
| `golden` | golden set의 기대 룰 id 실존 여부 + 하네스 존재 여부 | 하네스 부재 |

## 새 프로젝트(StockPin 등)에 적용하기

`config/*.json` 하나만 새로 쓰면 된다. 스키마:

- `collections`: 컬렉션별 `{path, idField(기본 "id"), aliasFields[], refs{필드→대상컬렉션}}`
- `edges`: `{path, fromField, toField, relationField, virtualPrefixes[], suspectVirtualPrefixes[]}`
- `rules`: `{path, conditionsField, conditionTypeRefs{조건키 → "컬렉션.타입필드" 또는 [복수]}}`
  — **conditionTypeRefs가 핵심**: 각 조건 키가 어떤 컬렉션의 어떤 타입 필드를 읽는지 선언하면
  범주 오류(엉뚱한 컬렉션의 타입을 참조)가 자동 탐지된다.
- `engine`: `{path, conditionKeyPattern}` — 엔진 소스에서 구현된 조건 키를 뽑는 regex.
  FinProof는 `'"(\w+)" in conditions'`. StockPin은 조건 dispatcher 구현 방식에 맞게 수정.
- `matcher`: `{minAliasLength, shortAsciiMax}` — 매처의 실제 길이 컷과 동일하게 설정.
- `goldenSet`: `{path, expectedRuleIdsField, harnessGlob}`

## golden set 실행 하네스 (의미 게이트)

정적 검사와 상호 보완인 **의미 게이트**의 참고 구현이 `golden-runner.finproof.ts`다
(FinProof의 `src/`에 놓고 `node_modules/.bin/tsx src/golden-runner.ts`로 실행;
실제 엔진을 임포트해 65 케이스를 돌리고 기대 riskLevel/action/룰 id와 대조).
FinProof 첫 실행 결과 **25/65(38%) 통과** — 룰↔seed 타입 탈동기, 국가 추론 실패 등
정적 검사가 못 잡는 계통 결함이 전부 이 하네스에서 드러났다.
상세: `../reports/03-golden-set-and-verification.md`.

## 한계 (정적 검사가 못 잡는 것)

- **의미적 커버리지 갭**: 룰의 termType 목록에 `military_coup`이 빠져 "쿠데타 기념일 광고"를
  놓치는 류의 결함은 타입이 실존하므로 vocab 검사를 통과한다. → **golden set 실행 하네스**가
  잡아야 함 (기대 룰이 실제로 발화하는지). 이 툴킷의 `golden` 검사는 정적 정합까지만 본다.
- **부정 조건의 자기 소등**: `dateMatch: false` 조건 룰이 날짜 겹침 시 꺼질 때 그 케이스를
  받는 상위 룰이 존재하는지는 룰 간 의미 관계라 정적으로 판정 불가. golden set에
  "경계 케이스 쌍"(같은 텍스트 × 날짜 안/밖)을 넣는 것으로 방어.

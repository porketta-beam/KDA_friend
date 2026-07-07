#!/usr/bin/env python3
"""ontology_audit — 온톨로지 seed와 소비 코드 사이의 무결성 게이트.

선언된 지식(seed JSON)이 실제로 시스템을 구속하는지를 검사한다.
원칙: 코드가 소비하지 않는 지식은 온톨로지가 아니라 문서다.

FinProof 레포 감사에서 실증된 4계열 검사를 도메인 비의존 config로 일반화한 것.
StockPin 등 다른 프로젝트는 config JSON만 새로 쓰면 된다.

검사 계열:
  refs    참조 무결성 — 엣지 endpoint·레코드 내 ref 필드가 실존 id로 해소되는지
  vocab   어휘 커버리지 — [룰이 참조하는 타입] ↔ [seed에 실존하는 타입] ↔
          [엔진이 구현한 조건 키] 3자 diff (죽은 룰·죽은 분기·범주 오류 탐지)
  aliases 별칭 린트 — 매처가 조용히 버리는 별칭(최소 길이 미달)과
          substring 충돌 위험 별칭(짧은 ASCII) 탐지
  schema  선언 스키마 드리프트 — schema 파일의 relation 선언 vs 엣지 실사용
  golden  golden set 정합 — 기대 룰 id가 룰 파일에 실존하는지 (하네스와 별개의 정적 검사)

사용:
  python3 ontology_audit.py --config config/finproof.json [refs|vocab|aliases|schema|golden|all]
  종료코드: 위반 발견 시 1 (CI 게이트용), --warn-only 시 항상 0
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import unicodedata
from collections import Counter
from pathlib import Path


def load_json(base: Path, rel: str):
    return json.loads((base / rel).read_text(encoding="utf-8"))


def norm(s: str) -> str:
    return " ".join(unicodedata.normalize("NFC", s or "").lower().split())


class Audit:
    def __init__(self, config_path: str):
        self.cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
        self.repo = Path(self.cfg["repoRoot"])
        self.base = self.repo / self.cfg["baseDir"]
        self.collections = {
            name: load_json(self.base, spec["path"])
            for name, spec in self.cfg["collections"].items()
        }
        self.violations = 0

    # ---------- helpers ----------

    def ids_of(self, name: str) -> set[str]:
        spec = self.cfg["collections"][name]
        return {r[spec.get("idField", "id")] for r in self.collections[name]}

    def authored_ids(self) -> set[str]:
        out: set[str] = set()
        for name in self.cfg["collections"]:
            out |= self.ids_of(name)
        return out

    def type_values(self, ref: str) -> set[str]:
        """'terms.termType' → 해당 컬렉션 레코드들의 타입 값 집합 (str 또는 list 필드 지원)."""
        coll, field = ref.split(".")
        vals: set[str] = set()
        for r in self.collections[coll]:
            v = r.get(field)
            if isinstance(v, str):
                vals.add(v)
            elif isinstance(v, list):
                vals.update(x for x in v if isinstance(x, str))
        return vals

    def report(self, level: str, msg: str):
        if level == "FAIL":
            self.violations += 1
        print(f"[{level}] {msg}")

    # ---------- checks ----------

    def check_refs(self):
        print("\n== refs: 참조 무결성 ==")
        authored = self.authored_ids()

        edges_cfg = self.cfg.get("edges")
        if edges_cfg:
            edges = load_json(self.base, edges_cfg["path"])
            f, t = edges_cfg.get("fromField", "from"), edges_cfg.get("toField", "to")
            endpoints = {e[f] for e in edges} | {e[t] for e in edges}
            virtual = endpoints - authored
            prefixes = tuple(edges_cfg.get("virtualPrefixes", []))
            unprefixed = sorted(v for v in virtual if not v.startswith(prefixes))
            by_prefix = Counter(
                next((p for p in prefixes if v.startswith(p)), "(none)") for v in virtual
            )
            print(f"  엣지 {len(edges)}개, endpoint {len(endpoints)}개 "
                  f"(authored 해소 {len(endpoints & authored)}, virtual {len(virtual)})")
            print(f"  virtual prefix 분포: {dict(by_prefix)}")
            if unprefixed:
                self.report("FAIL", f"허용 prefix 없는 virtual endpoint {len(unprefixed)}개: "
                                    f"{unprefixed[:10]}")
            # 'authored처럼 보이는' virtual — 오타/미작성 노드 의심군을 prefix별로 경고
            suspect_prefixes = edges_cfg.get("suspectVirtualPrefixes", [])
            for sp in suspect_prefixes:
                sus = sorted(v for v in virtual if v.startswith(sp))
                if sus:
                    self.report("WARN", f"'{sp}' prefix virtual {len(sus)}개 — 작성 노드 누락/오타 의심: {sus}")

        for name, spec in self.cfg["collections"].items():
            for ref_field, target in (spec.get("refs") or {}).items():
                target_ids = self.ids_of(target)
                dangling = [
                    (r[spec.get("idField", "id")], v)
                    for r in self.collections[name]
                    for v in (r.get(ref_field) or [])
                    if v not in target_ids
                ]
                if dangling:
                    self.report("FAIL", f"{name}.{ref_field} → {target}: dangling {len(dangling)}건 "
                                        f"{dangling[:8]}")
                else:
                    print(f"  {name}.{ref_field} → {target}: OK "
                          f"({sum(len(r.get(ref_field) or []) for r in self.collections[name])}건 전부 해소)")

    def check_vocab(self):
        print("\n== vocab: 룰↔seed↔엔진 3자 어휘 커버리지 ==")
        rules_cfg = self.cfg["rules"]
        rules = load_json(self.base, rules_cfg["path"])
        cond_field = rules_cfg.get("conditionsField", "conditions")
        rule_id = rules_cfg.get("idField", "id")

        # 1) 엔진이 구현한 조건 키 (소스에서 regex로 추출)
        eng_cfg = self.cfg["engine"]
        eng_src = (self.repo / eng_cfg["path"]).read_text(encoding="utf-8")
        impl = set(re.findall(eng_cfg["conditionKeyPattern"], eng_src))
        used_keys: dict[str, list[str]] = {}
        for r in rules:
            for k in r[cond_field]:
                used_keys.setdefault(k, []).append(r[rule_id])
        print(f"  엔진 구현 키 {len(impl)}개 / 룰 사용 키 {len(used_keys)}개")

        unknown_keys = {k: v for k, v in used_keys.items() if k not in impl}
        for k, ids in unknown_keys.items():
            self.report("FAIL", f"엔진이 모르는 조건 키 '{k}' — 조용히 무시됨. 사용 룰: {ids}")
        dead_rules = [r[rule_id] for r in rules
                      if not any(k in impl for k in r[cond_field])]
        for rid in dead_rules:
            self.report("FAIL", f"영구 불발 룰 '{rid}' — 모든 조건 키가 엔진 미구현")
        unused_impl = impl - set(used_keys)
        if unused_impl:
            self.report("WARN", f"어떤 룰도 사용하지 않는 엔진 키: {sorted(unused_impl)}")

        # 2) 조건 값 ↔ seed 타입 값 (범주 오류·존재하지 않는 타입 탐지)
        for key, type_refs in rules_cfg.get("conditionTypeRefs", {}).items():
            refs = type_refs if isinstance(type_refs, list) else [type_refs]
            existing: set[str] = set()
            for ref in refs:
                existing |= self.type_values(ref)
            for r in rules:
                v = r[cond_field].get(key)
                if v is None:
                    continue
                vals = v if isinstance(v, list) else [v]
                missing = [x for x in vals if isinstance(x, str) and x not in existing]
                if missing:
                    self.report("FAIL", f"룰 '{r[rule_id]}'의 {key}={missing} — "
                                        f"{refs} 어디에도 없는 값 (범주 오류 또는 오타). 해당 분기 영구 불발")

        # 3) seed 타입 중 어떤 룰도 참조하지 않는 것 (과잉 설계 지표)
        referenced: dict[str, set[str]] = {}
        for key, type_refs in rules_cfg.get("conditionTypeRefs", {}).items():
            refs = type_refs if isinstance(type_refs, list) else [type_refs]
            for r in rules:
                v = r[cond_field].get(key)
                vals = (v if isinstance(v, list) else [v]) if v is not None else []
                for ref in refs:
                    referenced.setdefault(ref, set()).update(
                        x for x in vals if isinstance(x, str))
        for ref, used in sorted(referenced.items()):
            existing = self.type_values(ref)
            unused = existing - used
            pct = 100 * len(unused) / len(existing) if existing else 0
            level = "WARN" if pct > 50 else "INFO"
            self.report(level, f"{ref}: 타입 {len(existing)}종 중 {len(unused)}종({pct:.0f}%)은 "
                               f"어떤 룰도 참조하지 않음")

    def check_aliases(self):
        print("\n== aliases: 매처 관점 별칭 린트 ==")
        m = self.cfg.get("matcher", {})
        min_len = m.get("minAliasLength", 2)
        short_max = m.get("shortAsciiMax", 4)
        unmatchable, short_ascii, owner_of = [], [], {}
        for name, spec in self.cfg["collections"].items():
            id_field = spec.get("idField", "id")
            for r in self.collections[name]:
                aliases: list[str] = []
                for f in spec.get("aliasFields", []):
                    v = r.get(f)
                    if isinstance(v, str):
                        aliases.append(v)
                    elif isinstance(v, list):
                        aliases.extend(x for x in v if isinstance(x, str))
                for a in aliases:
                    na = norm(a)
                    if len(na) < min_len:
                        unmatchable.append((name, r[id_field], a))
                    elif len(na) <= short_max and na.isascii() and na.isalpha():
                        short_ascii.append((name, r[id_field], na))
                    if len(na) >= min_len:
                        owner_of.setdefault(na, set()).add(f"{name}:{r[id_field]}")
        if unmatchable:
            self.report("FAIL", f"영구 매치 불가 별칭(정규화 후 길이<{min_len}) {len(unmatchable)}건 — "
                                f"작성됐지만 매처가 조용히 버림: {unmatchable[:10]}")
        if short_ascii:
            self.report("WARN", f"substring 충돌 위험 짧은 ASCII 별칭({short_max}자 이하) "
                                f"{len(short_ascii)}건: {sorted(set(short_ascii))[:15]}")
        dup = {a: o for a, o in owner_of.items() if len(o) > 1}
        if dup:
            self.report("INFO", f"복수 엔티티가 공유하는 별칭 {len(dup)}건 "
                                f"(동시 활성 — 의도 여부 확인): "
                                f"{dict(list(dup.items())[:5])}")

    def check_schema(self):
        print("\n== schema: 선언 스키마 드리프트 ==")
        sc = self.cfg.get("schemaDecl")
        if not sc:
            print("  (schemaDecl 미설정 — 건너뜀)")
            return
        decl = load_json(self.base, sc["path"])
        declared = set(decl.get(sc.get("relationTypesField", "relationTypes"), []))
        edges_cfg = self.cfg["edges"]
        edges = load_json(self.base, edges_cfg["path"])
        used = {e[edges_cfg.get("relationField", "relation")] for e in edges}
        undeclared = used - declared
        unused_decl = declared - used
        print(f"  선언 relation {len(declared)}종 / 실사용 {len(used)}종")
        if undeclared:
            self.report("FAIL", f"데이터가 쓰지만 스키마 미선언 relation {len(undeclared)}종: "
                                f"{sorted(undeclared)}")
        if unused_decl:
            self.report("WARN", f"선언됐지만 미사용 relation: {sorted(unused_decl)}")

    def check_golden(self):
        print("\n== golden: golden set 정적 정합 ==")
        g = self.cfg.get("goldenSet")
        if not g:
            print("  (goldenSet 미설정 — 건너뜀)")
            return
        cases = load_json(self.base, g["path"])
        rules = load_json(self.base, self.cfg["rules"]["path"])
        rule_ids = {r[self.cfg["rules"].get("idField", "id")] for r in rules}
        bad = [
            (c.get("id"), x)
            for c in cases
            for x in (c.get(g.get("expectedRuleIdsField", "expectedMatchedRuleIds")) or [])
            if x not in rule_ids
        ]
        print(f"  케이스 {len(cases)}건")
        if bad:
            self.report("FAIL", f"실존하지 않는 룰 id를 기대하는 케이스 {len(bad)}건: {bad[:8]}")
        else:
            print("  기대 룰 id 전부 실존: OK")
        harness = g.get("harnessGlob")
        if harness and not list(self.repo.glob(harness)):
            self.report("WARN", f"golden set 실행 하네스 없음 (glob '{harness}' 매치 0) — "
                                f"실행되지 않는 golden set은 지식이 아니라 장식")


CHECKS = ["refs", "vocab", "aliases", "schema", "golden"]


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    ap.add_argument("checks", nargs="*", default=["all"],
                    help=f"실행할 검사: {CHECKS} 또는 all (기본)")
    ap.add_argument("--warn-only", action="store_true", help="위반이 있어도 종료코드 0")
    args = ap.parse_args()

    audit = Audit(args.config)
    selected = CHECKS if (not args.checks or "all" in args.checks) else args.checks
    for c in selected:
        getattr(audit, f"check_{c}")()

    print(f"\n총 위반(FAIL) {audit.violations}건")
    sys.exit(0 if (args.warn_only or audit.violations == 0) else 1)


if __name__ == "__main__":
    main()

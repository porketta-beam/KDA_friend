import { analyzeSocialContextKg } from "./server/analysis/social-context-kg-engine";
import type { ReviewCase } from "./domain/types";
import cases from "../data/social-context/global-merged/combined/social-context-test-cases.json";

type GoldenCase = {
  id: string;
  countryId: string;
  plannedPublishDate: string;
  text: string;
  productType: string;
  channelType: string[];
  expectedRiskLevel: string;
  expectedSuggestedAction: string;
  expectedMatchedRuleIds: string[];
  reason?: string;
};

const goldens = cases as GoldenCase[];
const results: any[] = [];
let passed = 0;

for (const c of goldens) {
  const review = {
    id: c.id,
    title: "",
    affiliate: "",
    productType: c.productType,
    channelType: c.channelType,
    plannedPublishDate: c.plannedPublishDate,
    status: "open",
    highestRiskLevel: "info",
    requester: "",
    reviewer: "",
    promotionalCopy: c.text,
    disclosure: "",
    productDescription: "",
    missingMaterials: [],
    files: [],
    issues: [],
    expectedDraft: "",
    currentVersion: 1
  } as unknown as ReviewCase;

  const matches = analyzeSocialContextKg({ review, extractedDocuments: [] });
  const actualRiskLevel = matches[0]?.riskLevel ?? "info";
  const actualAction = matches[0]?.suggestedAction ?? "approve";
  const actualRuleIds = matches.map((m) => m.rule.id);

  const riskOk = actualRiskLevel === c.expectedRiskLevel;
  const actionOk = actualAction === c.expectedSuggestedAction;
  const rulesOk = c.expectedMatchedRuleIds.every((r) => actualRuleIds.includes(r));
  const pass = riskOk && actionOk && rulesOk;
  if (pass) passed++;

  results.push({
    id: c.id,
    pass,
    riskOk,
    actionOk,
    rulesOk,
    countryId: c.countryId,
    countryIdsInferred: null,
    expected: `${c.expectedRiskLevel}/${c.expectedSuggestedAction}/[${c.expectedMatchedRuleIds.join(",")}]`,
    actual: `${actualRiskLevel}/${actualAction}/[${actualRuleIds.join(",")}]`,
    expectedRuleIds: c.expectedMatchedRuleIds,
    actualRuleIds
  });
}

console.log(JSON.stringify({ total: goldens.length, passed, results }, null, 2));

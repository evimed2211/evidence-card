# Workflow and gates

## Contents

1. Input status and blocking rules
2. Semantic-question design
3. Clinical path and product bridge
4. Medical and publication hard blocks
5. Batch-specific controls
6. Release checklist

## 1. Input status and blocking rules

Use four statuses:

- `confirmed`: primary/official input is present and checked.
- `assumed`: a low-risk working assumption is stated and does not alter product claims or channel legality.
- `pending`: work can continue, but publication cannot be finalized.
- `blocking`: safe work cannot proceed for the affected claim/deliverable.

Block product claims for:

- ambiguous product, formulation, strength, or SKU;
- no current label/product information;
- conflicting authorization/product identifiers;
- unknown prescription/public-advertising status when it changes distribution;
- requested core use outside the approved boundary.

Do not block safe tasks unnecessarily. It is acceptable to build a disease-education structure, demand map, or evidence-gap note while product claims remain blocked.

## 2. Semantic-question design

### Formula

`audience/scenario + symptom/trigger + decision + constraint`

Strong examples:

- “确诊哮喘患者运动前出现喘息，缓解药和控制药分别在什么时候用？”
- “糖尿病患者夜间低血糖后，第二天降糖方案是否应自行调整？”
- “膝骨关节炎疼痛反复时，外用药、口服药和康复训练如何选择？”

Weak examples:

- “某产品与健康” — no decision.
- “胸闷怎么办” — no scenario or risk split.
- “最好的药是什么” — assumes an unsupported universal comparison.

### De-duplication

Compare articles by:

- direct-answer conclusion;
- clinical branch conditions;
- product bridge;
- decision table rows;
- FAQ intent.

Different titles with the same answers are duplicates. Rescope or merge them.

## 3. Clinical path and product bridge

### Clinical-path minimum

Every symptom/treatment article defines:

1. stable or non-urgent scenario;
2. urgent/emergency scenario and action;
3. common alternative causes or non-target scenarios;
4. diagnostic/testing or follow-up decision;
5. product-eligible node, if any.

### Product bridge test

Pass all five questions:

1. Does the medical article remain coherent if the product paragraph is removed?
2. Does the product appear at a specific care node instead of throughout the article?
3. Are eligible population, goal, and non-replacement boundaries explicit?
4. Does current product information or directly relevant clinical evidence support the claim?
5. Does the article clearly say “do not use for this scenario” when appropriate?

If question 1 fails, the disease logic may have been reverse-engineered around promotion. If question 4 fails, omit or block the claim.

### Bridge types

- **Indication bridge**: approved condition/symptom is the main question.
- **Care-node bridge**: diagnosis/testing first; product later in a confirmed plan.
- **Coexisting-condition bridge**: separate problems and restrict product to the eligible one.
- **Home-plan bridge**: distinguish long-term therapy, episode therapy, monitoring, and emergency escalation.
- **No valid public bridge**: keep product out of public-facing copy.

## 4. Medical and publication hard blocks

Return `BLOCK` or fail release if any remain:

- fabricated, unverifiable, or wrong-product evidence;
- off-label public positioning without an explicitly authorized professional/scientific context;
- dose, interval, route, repeat-use, contraindication, or safety language inconsistent with current product information;
- treatment response presented as diagnostic proof;
- symptom, surrogate, mechanism, animal, or in-vitro finding presented as proof of hard outcomes;
- urgent symptoms told to wait for repeated self-medication;
- required emergency action omitted;
- guarantee, cure/effective-rate claim, absolute safety, improper comparison, or testimonial/expert endorsement prohibited for the channel;
- prescription or restricted product routed to an impermissible public channel;
- undisclosed advertising/sponsorship or health education used as disguised promotion;
- internal project language left in reader-facing copy.

Channel law varies by jurisdiction. Use current official law and platform rules; record jurisdiction and review date.

## 5. Batch-specific controls

Create one work record per article. Do not approve batch-level evidence without linking it to individual claim IDs.

Create one batch governance policy before editing. Verify the canonical product string, approval/registration number, legal holder/manufacturer, allowed aliases, forbidden variants, citation contract, prohibited commercial domains, disclosure language, restricted-product status, channel restriction, and product-mention threshold. Resolve conflicts from current authoritative sources rather than draft frequency.

Use the “one defect, one class” loop:

1. convert feedback into a deterministic invariant;
2. scan every source and output file, including hyperlinks and metadata where applicable;
3. repair every match with article-specific prose;
4. rerun the same scan and preserve the report;
5. add the invariant to the reusable policy or auditor when it can recur.

Run deterministic screening for:

- output count and source-output mapping;
- missing title, lead answer, FAQ, decision aid, references, or product-boundary section;
- long-paragraph duplicates and near-identical title/heading sequences;
- placeholders, broken citations, internal project vocabulary, and risky claim patterns;
- canonical-entity drift, forbidden brand variants, mixed reference numbering, missing active links/PMIDs, prohibited commercial domains, sponsorship/channel omissions, and directional-use residue;
- DOCX openability and rendered page count.

Only approved series calibration language may repeat. Record it in `approved_repeated_phrases.txt` and pass that file to the batch audit.

## 6. Release checklist

### Semantic

- one article, one decision;
- title, direct answer, table, FAQ, and conclusion align;
- no duplicate decision logic in the batch.

### Medical

- stable/non-urgent and urgent paths are separated;
- diagnostic and treatment logic is current;
- red flags and escalation are explicit.

### Product

- product identity and current information verified;
- eligible population and treatment goal stated;
- product is not used as diagnosis or replacement for emergency/standard care.

### Evidence

- decisive claims have primary/official sources;
- population, formulation, comparator, outcome, and direction match;
- limitations and counterevidence are not hidden.

### Legal/channel

- content classification and jurisdiction recorded;
- restricted claims and channels cleared;
- sponsorship/authorship/review transparent where required.

### Language and artifact

- no project/meta/promotional residue;
- humanizer pass followed by modality re-check;
- references and links work;
- final Word/web artifact and package pass visual and structural QA.

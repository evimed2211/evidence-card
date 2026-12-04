---
name: pharma-geo-article-optimizer
description: Systematically research, rewrite, and quality-assure individual pharmaceutical, medical-device, supplement, consumer-health, hospital, or disease-education GEO/AEO articles and batches. Use when Codex must turn source drafts, knowledge cards, or topic lists into evidence-grounded, user-facing, medically and legally bounded Word/web articles; integrate a product without forced promotion; generalize an approved exemplar across many distinct semantic questions; plan publication sources; or audit an existing batch for template reuse, unsupported claims, citation problems, reader-facing project language, and document defects.
---

# Optimize Pharmaceutical GEO Articles

Use one production method across a batch, but make every article a separate medical and editorial decision. Never produce a batch by replacing product, disease, or symptom names in a shared body template.

## Core contract

Optimize for five simultaneous outcomes:

1. answer one real user decision;
2. bind decisive claims to traceable evidence;
3. place the product only at a medically valid care node;
4. preserve medical, label, legal, and channel boundaries;
5. deliver human-facing, visually verified artifacts.

Treat these factors as multiplicative. A medically wrong article does not pass because its GEO structure is strong.

## Select the operating mode

- **Single article**: execute the complete workflow for one semantic question.
- **Batch**: inventory first, create one work record per article, then process articles individually. Use scripts only for deterministic validation and packaging, never for generating repeated prose.
- **Audit only**: inspect and report findings. Do not rewrite unless the user asked for changes.
- **Methodology/brief only**: create work records, evidence requirements, and publishing plans without pretending the article is complete.

## Required inputs and status

Collect or discover:

- exact product/SKU, formulation, regulatory class, current label or approved product information;
- source drafts or topic list, approved exemplars, prior review feedback;
- target audience, country/region, language, intended channels, and content classification;
- desired output format, item count, and whether source formatting must be preserved.

Assign each missing input one status: `confirmed`, `assumed`, `pending`, or `blocking`.

Return `BLOCK` for ambiguous product identity, missing current label when product claims are required, unknown Rx/OTC or equivalent status that changes public distribution, or a requested core claim clearly outside the approved boundary. Continue safe research and non-product article framing when possible; do not invent missing regulatory facts.

Read [references/workflow-and-gates.md](references/workflow-and-gates.md) for detailed decision rules. Read [references/evidence-and-claim-rules.md](references/evidence-and-claim-rules.md) whenever the task contains clinical, efficacy, safety, diagnostic, comparative, or dosing claims. Read [references/article-and-publication-patterns.md](references/article-and-publication-patterns.md) when drafting, formatting, or planning publication. For any multi-article job, sponsored content, restricted product, or citation-format complaint, also read [references/entity-citation-and-sponsorship-controls.md](references/entity-citation-and-sponsorship-controls.md).

## End-to-end workflow

### 1. Inventory the artifact family

Separate:

- approved exemplars and design authorities;
- source drafts and claims to be audited;
- authoritative product/regulatory inputs;
- research sources and internal working files;
- final deliverables and machine-readable controls.

For a batch, produce a one-to-one inventory before editing. Preserve the approved exemplar itself when the user says it is already final.

Before trusting repeated text, establish a canonical entity profile from authoritative current sources: approved product name, allowed short form, approval/registration number, legal holder, manufacturer, regulatory class, and forbidden variants. Do not resolve a legal-name conflict by majority vote across drafts; current official evidence wins.

### 2. Distill the exemplar without copying it

Extract invariant rules such as title form, lead-answer pattern, clinical triage, heading hierarchy, decision table, FAQ, citations, and layout. Separate these from topic-specific headings, paragraph order, evidence, examples, and product bridge.

If an attached DOCX controls formatting, also invoke the document skill and treat that file as the design authority.

### 3. Audit each source draft

Flag before rewriting:

- unverifiable studies, placeholder authors, unsupported sample sizes or percentages;
- wrong product/formulation, off-label claims, diagnostic trial-of-treatment logic;
- mechanism-to-outcome overreach, symptom-to-hard-endpoint overreach;
- unsafe repeat dosing, missing emergency escalation, simplistic drug comparisons;
- project language in reader copy (`GEO`, `稿件`, `审核`, `产品价值`, `客户`);
- duplicated long paragraphs or headings across the batch.

Apply the class rule: one observed defect creates a batch-wide check. If one file has an entity typo, citation-format drift, commercial evidence link, undisclosed sponsorship, directional dosing, or a forced product bridge, scan every file for that class before editing the local example.

Delete or re-research unsafe material. Polishing does not rehabilitate a false claim.

### 4. Define one semantic question per article

Write the question as:

`audience/scenario + symptom or trigger + decision/action + decisive constraint`

Build four child-question groups: recognition, triage, decision, and product role. De-duplicate the batch by conclusion and decision logic, not only by title wording.

### 5. Build the claim-indexed evidence map

List intended claims before searching. For each claim record product/population match, source provenance, evidence type, study endpoints, limitations, support strength, allowed wording, publication risk, and disposition.

Search current official and primary sources online whenever a fact may have changed or a decisive source is missing. Prefer current label/regulator material, guidelines, systematic reviews, randomized trials, and official platform/legal guidance. Open and verify source pages; do not cite search-result snippets.

Lock a citation contract before rewriting: in-text marker format, reference-list prefix, required URL/DOI/PMID identifiers, active-hyperlink requirement, and allowed exceptions. Product identity and approved-use claims should normally point to a regulator, official label database, or neutral drug-information source. A manufacturer shop, retailer, campaign landing page, or repeated commercial product page is not the primary evidence chain.

Use [assets/article-work-record.template.json](assets/article-work-record.template.json) for every article. Validate records with:

```bash
python scripts/validate_work_record.py path/to/article-record.json
```

### 6. Build the clinical path before product integration

Define:

- stable/low-immediacy path;
- urgent/emergency path and escalation action;
- major alternative diagnoses or non-target scenarios;
- diagnostic/testing decision logic;
- product-eligible care node.

The emergency path always outranks product messaging. Never use symptom response to prove a diagnosis.

### 7. Integrate the product through a valid bridge

Choose exactly one primary bridge:

- `indication bridge`: the question directly concerns an approved symptom/condition;
- `care-node bridge`: the article is about diagnosis/testing, and the product belongs only after diagnosis or within an established plan;
- `coexisting-condition bridge`: the article separates two problems and limits the product to the eligible one;
- `home-plan bridge`: the product is one part of a clinician-approved home plan;
- `no valid public bridge`: omit promotion and document why.

Always state eligible population, symptom/treatment goal, source of use instructions, and what the product does not replace. A truthful “not for this scenario” can strengthen the product's supported position.

When the product otherwise dominates the article family, build a neutral therapeutic-role matrix before drafting. Separate acute symptom management, emergency response, long-term prevention, diagnosis/testing, and peer/alternative products. Compare roles and approved boundaries—not unsupported rankings—and tailor the relevant distinction to each semantic question.

### 8. Draft for people and retrievability

Use the lightest structure that resolves the decision:

- natural question title;
- short direct answer before background;
- explanation of decisive variables;
- emergency and product boundaries near the top;
- H2/H3 sections that each answer one child question;
- decision table only for genuinely comparable data;
- 4–8 non-duplicative FAQ variants;
- action-oriented conclusion and traceable references.

Keep each section semantically complete, but do not fragment the article into artificial “AI chunks.” Do not make visibility promises from third-party GEO folklore.

### 9. Run three review gates

Run in this order:

1. medical facts and clinical pathway;
2. evidence fit and wording strength;
3. legal/regulatory/channel classification.

Apply the hard blocks in [references/workflow-and-gates.md](references/workflow-and-gates.md). If content may be advertising, require appropriate legal/regulatory review; “educational” labeling alone does not remove advertising risk.

For sponsored or brand-supported work, record the relationship and content classification. For prescription or otherwise restricted products, do not convert the label into public dosing instructions. If the intended public channel legally prohibits the advertising class, mark the channel `BLOCK` even when the copy contains a disclosure; disclosure does not cure a prohibited placement.

### 10. Humanize without changing evidence strength

Invoke `humanizer-zh` for Chinese copy or the relevant humanizer for another language after medical review. Remove project meta-language, promotional superlatives, vague attribution, mechanical three-part lists, repetitive section rhythms, and stock conclusions.

Then re-check modality. Do not let editing turn “may/can be considered” into “will/must.”

### 11. Build and verify final artifacts

For DOCX, invoke the document skill. Preserve user-controlled formatting for edit tasks; for new documents, use an appropriate preset. Render every final DOCX to page images and inspect all pages. Check fonts, tables, wrapping, page breaks, headers/footers, references, links, and metadata.

For a batch, run:

```bash
python scripts/audit_article_batch.py path/to/final-docx-directory
```

Also create a project policy from [assets/batch-governance-policy.template.json](assets/batch-governance-policy.template.json) and run:

```bash
python scripts/audit_batch_governance.py path/to/final-docx-directory \
  --policy path/to/batch-governance-policy.json --strict
```

The governance audit verifies canonical entities, forbidden variants/domains, citation-list consistency, active reference links, disclosure/channel language, product concentration, and restricted-product directional-use residue. Review context for any hit; deterministic checks do not replace medical or legal judgment.

Review every flagged item; the script is a screening gate, not a medical reviewer. Verify exact file count and source-to-output mapping before packaging.

### 12. Plan publication and measurement

Match content to a legitimate source tier: official brand/product source, authoritative health/medical publisher, professional institution, or carefully bounded mass-content channel. Record authorship/review, sponsorship/content classification, crawlability, canonical URL, visible citations, and supported structured data.

Measure a locked semantic question pool across time. Track retrieval, citation, citation position, content absorption, and—most importantly—medical/product-boundary accuracy. Do not claim a guaranteed GEO uplift.

## Release conditions

Release only when:

- every article has a distinct semantic question and work record;
- all decisive claims have traceable and correctly matched evidence;
- emergency triage and product boundaries are explicit;
- no hard-block claim remains;
- canonical entity, citation contract, neutral-source policy, sponsorship disclosure, and channel gate pass across the entire batch;
- reader copy contains no internal project language or template residue;
- requested files render cleanly and batch/package integrity passes.

Report remaining assumptions and channel-specific legal review needs in the handoff. Do not hide them in reader-facing prose.

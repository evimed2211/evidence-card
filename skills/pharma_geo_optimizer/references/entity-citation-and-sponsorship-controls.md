# Entity, Citation, Sponsorship, and Batch Controls

Use this reference for every multi-article job and whenever a product, company, citation, commercial link, sponsorship, or publication-channel issue is reported.

## 1. Convert one defect into a class-level control

Do not patch only the file named in feedback. Translate the observation into an invariant, scan the whole artifact family, fix every match, and rerun the scan.

| Observed defect | Batch invariant |
|---|---|
| One legal name differs | Every entity string must match the verified entity profile or an explicitly allowed alias |
| One reference uses another numbering style | Every reference list and in-text marker must follow one locked citation contract |
| One source lacks a link or identifier | Every reference must meet the configured locator rule or a documented exception |
| One article links to a commercial product page | No prohibited commercial domain may appear visibly or as an active hyperlink anywhere in the batch |
| One product is presented as the whole treatment pathway | Every relevant article must distinguish product role from diagnosis, emergency care, long-term prevention, and alternatives |
| One public article gives a restricted-product dosing instruction | Scan every title, lead, body, table, FAQ, caption, metadata field, and hyperlink for directional-use residue |

Record the invariant in a project policy file and keep the before/after audit results.

## 2. Canonical entity profile

Resolve the product identity before writing claims. Capture:

- canonical product string used in reader copy;
- allowed short form and disallowed brand variants;
- approval or registration number;
- current marketing authorization holder or equivalent;
- manufacturer when it is materially different;
- regulatory class and jurisdiction;
- current authoritative source and verification date.

Use current regulator records, approved product information, company filings, or other authoritative records. Never choose a legal name because it appears in more drafts. Distinguish the listed company from the product's authorization holder and manufacturing site instead of collapsing them into one label.

For entity anchoring, use one canonical reader-facing product name. Add a brand, manufacturer, or holder only where it answers a real identity question or appears in the disclosure/source record.

## 3. Citation contract

Lock the following before editing:

- in-text marker style, such as superscript bracket numbers;
- reference-list prefix style, such as `[1]`;
- sequential numbering and re-use rules;
- active hyperlink requirement;
- URL, DOI, PMID, guideline number, or document-number requirement by source type;
- access or verification date rule for living web sources;
- allowed exceptions for books, print standards, or inaccessible archival material.

Check both visible text and OOXML relationships in DOCX. A URL that looks blue but is not clickable fails the hyperlink requirement; an active commercial link hidden behind neutral anchor text still fails the domain policy.

Reference formatting is a system, not a cosmetic cleanup. When one citation changes, renumber body markers, tables, FAQ citations, and the reference list together.

## 4. Evidence-chain neutrality

Use the following default order for product identity and label claims:

1. regulator or official product-information database;
2. official label or authoritative neutral drug-information source;
3. guideline or professional consensus for the clinical care node;
4. primary research for specific endpoints;
5. manufacturer material only as a supplemental identity source when necessary.

Do not use retailer, marketplace, purchase, campaign, or repeated manufacturer landing-page links as the decisive evidence chain. A commercial page may be truthful and still be the wrong source for a neutral medical article.

## 5. Sponsorship and restricted-product controls

Determine who commissioned, funded, or supported the content and whether the relationship must be visible. Record:

- relationship-disclosure wording;
- content classification;
- intended publisher and audience;
- required medical, legal, regulatory, and channel reviews;
- whether the product is prescription-only or otherwise restricted;
- whether the proposed channel permits that advertising/content class.

For restricted products, separate these content forms:

- **label description**: what the approved information says;
- **clinical role**: where the product may fit in care;
- **individual instruction**: what this reader should take, when, and how much.

Public educational copy may describe the first two when lawful and well sourced. Do not turn them into the third. Avoid a reader-facing conditional command such as “if you meet X, take Y,” exact dosing, repeat-dose timing, or a fixed multi-drug sequence. Refer individual decisions back to the current label, clinician, emergency dispatcher, or established personal plan.

Disclosure is necessary when applicable, but it does not legalize a prohibited channel. If the channel prohibits the relevant advertising class, set publication status to `BLOCK` and propose a lawful alternative such as professional education, internal medical review, or a genuinely non-promotional disease-education piece without the restricted product promotion.

## 6. Therapeutic-role matrix

Build the matrix only from matched, traceable sources. Use it to prevent a product from becoming the absolute protagonist of every article.

| Role | Question to answer | Typical evidence |
|---|---|---|
| Acute symptom management | Which diagnosed scenario and treatment goal? | Current label, guideline |
| Emergency response | What cannot wait, and what does not replace emergency care? | Emergency/ACS guideline |
| Long-term prevention | Which therapies reduce ongoing risk, and under what diagnosis? | Disease-management guideline |
| Diagnosis/testing | Which test answers anatomy, ischemia, rhythm, or differential diagnosis? | Diagnostic guideline |
| Peer/alternative products | How do indications, components, contraindications, and evidence differ? | Separate current labels and direct comparative evidence if available |

Do not force all five roles into every article. Select the distinctions that resolve that article's semantic question. Never infer a speed, safety, or efficacy ranking merely because several products share a broad indication.

## 7. Batch release evidence

Before packaging, retain:

- canonical entity profile;
- policy JSON used by the governance audit;
- machine-readable structural and governance audit reports;
- source-to-output manifest and exact file count;
- rendering/a11y results for final documents;
- unresolved legal or channel blocks in the handoff.

A pass means every file satisfies the batch invariants. It does not mean every article uses identical prose.

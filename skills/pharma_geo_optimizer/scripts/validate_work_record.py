#!/usr/bin/env python3
"""Validate a pharma GEO article work record without third-party packages."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlparse


TOP_REQUIRED = [
    "document_id", "version", "jurisdiction", "semantic_question",
    "audience_and_scenario", "direct_answer", "emergency_path",
    "decision_variables", "product_bridge", "claims", "article_structure",
    "release_plan", "qa",
]
QA_KEYS = ["semantic", "medical", "product", "evidence", "legal", "geo", "language", "document", "publication"]
CLAIM_DECISIONS = {"keep", "qualify", "delete", "pending-medical", "pending-legal"}
SUPPORT = {"direct", "indirect", "unsupported"}
BRIDGES = {"indication bridge", "care-node bridge", "coexisting-condition bridge", "home-plan bridge", "no valid public bridge"}
STATUS = {"confirmed", "assumed", "pending", "blocking"}
QA_STATUS = {"pass", "fail", "pending", "not-applicable"}
PUBLIC_RELEASE_STATUS = {"approved", "pending", "blocked", "not-applicable"}


def is_url(value: object) -> bool:
    if not isinstance(value, str):
        return False
    u = urlparse(value)
    return u.scheme in {"http", "https"} and bool(u.netloc)


def require(d: object, key: str, path: str, errors: list[str]):
    if not isinstance(d, dict) or key not in d:
        errors.append(f"{path}.{key}: missing")
        return None
    return d[key]


def nonempty_string(value: object, path: str, errors: list[str], min_length: int = 1):
    if not isinstance(value, str) or len(value.strip()) < min_length:
        errors.append(f"{path}: expected non-empty string (min {min_length})")


def validate(data: object) -> list[str]:
    errors: list[str] = []
    if not isinstance(data, dict):
        return ["root: expected JSON object"]
    for key in TOP_REQUIRED:
        require(data, key, "root", errors)

    for key in ["document_id", "version", "jurisdiction"]:
        if key in data:
            nonempty_string(data[key], key, errors)
    if "semantic_question" in data:
        nonempty_string(data["semantic_question"], "semantic_question", errors, 8)
    if "direct_answer" in data:
        nonempty_string(data["direct_answer"], "direct_answer", errors, 30)

    pp = data.get("product_profile", {})
    if pp:
        for key in ["product_name", "generic_or_category_name", "formulation_or_sku", "regulatory_class", "status"]:
            require(pp, key, "product_profile", errors)
        if pp.get("status") not in STATUS:
            errors.append(f"product_profile.status: must be one of {sorted(STATUS)}")
        source = pp.get("current_product_information_source")
        if source and not is_url(source):
            errors.append("product_profile.current_product_information_source: expected http(s) URL")

    entity = data.get("entity_policy")
    if entity is not None:
        for key in ["canonical_product_string", "allowed_short_forms", "forbidden_variants", "approval_or_registration", "legal_holder", "manufacturer", "authoritative_source", "verified_date"]:
            require(entity, key, "entity_policy", errors)
        for key in ["canonical_product_string", "approval_or_registration", "legal_holder", "manufacturer", "verified_date"]:
            nonempty_string(entity.get(key), f"entity_policy.{key}", errors)
        for key in ["allowed_short_forms", "forbidden_variants"]:
            if not isinstance(entity.get(key), list):
                errors.append(f"entity_policy.{key}: expected list")
        if not is_url(entity.get("authoritative_source")):
            errors.append("entity_policy.authoritative_source: expected http(s) URL")

    citation_policy = data.get("citation_policy")
    if citation_policy is not None:
        for key in ["in_text_style", "reference_prefix", "active_hyperlinks_required", "identifier_rule", "prohibited_commercial_domains"]:
            require(citation_policy, key, "citation_policy", errors)
        for key in ["in_text_style", "reference_prefix", "identifier_rule"]:
            nonempty_string(citation_policy.get(key), f"citation_policy.{key}", errors)
        if not isinstance(citation_policy.get("active_hyperlinks_required"), bool):
            errors.append("citation_policy.active_hyperlinks_required: expected boolean")
        if not isinstance(citation_policy.get("prohibited_commercial_domains"), list):
            errors.append("citation_policy.prohibited_commercial_domains: expected list")

    sponsorship = data.get("sponsorship_and_channel")
    if sponsorship is not None:
        for key in ["relationship", "reader_disclosure", "restricted_product", "intended_channel", "channel_rule_source", "public_release_status"]:
            require(sponsorship, key, "sponsorship_and_channel", errors)
        for key in ["relationship", "reader_disclosure", "intended_channel"]:
            nonempty_string(sponsorship.get(key), f"sponsorship_and_channel.{key}", errors)
        if not isinstance(sponsorship.get("restricted_product"), bool):
            errors.append("sponsorship_and_channel.restricted_product: expected boolean")
        if not is_url(sponsorship.get("channel_rule_source")):
            errors.append("sponsorship_and_channel.channel_rule_source: expected http(s) URL")
        if sponsorship.get("public_release_status") not in PUBLIC_RELEASE_STATUS:
            errors.append(f"sponsorship_and_channel.public_release_status: must be one of {sorted(PUBLIC_RELEASE_STATUS)}")

    audience = data.get("audience_and_scenario")
    if isinstance(audience, dict):
        for key in ["audience", "scenario", "decision"]:
            value = require(audience, key, "audience_and_scenario", errors)
            if value is not None:
                nonempty_string(value, f"audience_and_scenario.{key}", errors)

    emergency = data.get("emergency_path")
    if isinstance(emergency, dict):
        for key in ["red_flags", "action", "must_not_wait_for"]:
            require(emergency, key, "emergency_path", errors)
        if not isinstance(emergency.get("red_flags"), list) or not emergency.get("red_flags"):
            errors.append("emergency_path.red_flags: expected at least one item; use 'not applicable' with rationale only for non-clinical topics")
        nonempty_string(emergency.get("action"), "emergency_path.action", errors)

    variables = data.get("decision_variables")
    if not isinstance(variables, list) or len(variables) < 2:
        errors.append("decision_variables: expected at least two decision variables")

    bridge = data.get("product_bridge")
    if isinstance(bridge, dict):
        for key in ["bridge_type", "eligible_population", "treatment_goal", "use_source", "not_a_replacement_for"]:
            require(bridge, key, "product_bridge", errors)
        if bridge.get("bridge_type") not in BRIDGES:
            errors.append(f"product_bridge.bridge_type: must be one of {sorted(BRIDGES)}")
        for key in ["eligible_population", "treatment_goal", "use_source"]:
            nonempty_string(bridge.get(key), f"product_bridge.{key}", errors)
        if not isinstance(bridge.get("not_a_replacement_for"), list) or not bridge.get("not_a_replacement_for"):
            errors.append("product_bridge.not_a_replacement_for: expected at least one item")

    role_matrix = data.get("therapeutic_role_matrix")
    if role_matrix is not None:
        for key in ["acute_symptom_management", "emergency_response", "long_term_prevention", "diagnosis_or_testing", "peers_or_alternatives"]:
            require(role_matrix, key, "therapeutic_role_matrix", errors)
        for key in ["acute_symptom_management", "emergency_response", "long_term_prevention", "diagnosis_or_testing"]:
            nonempty_string(role_matrix.get(key), f"therapeutic_role_matrix.{key}", errors)
        if not isinstance(role_matrix.get("peers_or_alternatives"), list):
            errors.append("therapeutic_role_matrix.peers_or_alternatives: expected list")

    claims = data.get("claims")
    claim_ids: set[str] = set()
    if not isinstance(claims, list) or not claims:
        errors.append("claims: expected at least one claim")
    else:
        for i, claim in enumerate(claims):
            path = f"claims[{i}]"
            if not isinstance(claim, dict):
                errors.append(f"{path}: expected object")
                continue
            for key in ["claim_id", "claim", "population_or_scenario", "source", "evidence_type", "support_strength", "allowed_wording", "publication_risks", "decision"]:
                require(claim, key, path, errors)
            cid = claim.get("claim_id")
            if not isinstance(cid, str) or not re.fullmatch(r"C-[0-9]{2,}", cid):
                errors.append(f"{path}.claim_id: expected C-01 style ID")
            elif cid in claim_ids:
                errors.append(f"{path}.claim_id: duplicate {cid}")
            else:
                claim_ids.add(cid)
            if claim.get("support_strength") not in SUPPORT:
                errors.append(f"{path}.support_strength: must be one of {sorted(SUPPORT)}")
            if claim.get("decision") not in CLAIM_DECISIONS:
                errors.append(f"{path}.decision: must be one of {sorted(CLAIM_DECISIONS)}")
            if claim.get("support_strength") == "unsupported" and claim.get("decision") == "keep":
                errors.append(f"{path}: unsupported claim cannot have decision=keep")
            source = claim.get("source")
            if isinstance(source, dict):
                for key in ["title", "organization_or_journal", "year", "url"]:
                    require(source, key, f"{path}.source", errors)
                if not is_url(source.get("url")):
                    errors.append(f"{path}.source.url: expected http(s) URL")

    structure = data.get("article_structure")
    if isinstance(structure, dict):
        for key in ["title", "lead_answer", "sections", "faqs", "references_complete"]:
            require(structure, key, "article_structure", errors)
        nonempty_string(structure.get("title"), "article_structure.title", errors, 8)
        nonempty_string(structure.get("lead_answer"), "article_structure.lead_answer", errors, 30)
        sections = structure.get("sections")
        if not isinstance(sections, list) or len(sections) < 3:
            errors.append("article_structure.sections: expected at least three sections")
        else:
            for i, section in enumerate(sections):
                ids = section.get("claim_ids", []) if isinstance(section, dict) else []
                for cid in ids:
                    if cid not in claim_ids:
                        errors.append(f"article_structure.sections[{i}].claim_ids: unknown {cid}")
        faqs = structure.get("faqs")
        if not isinstance(faqs, list) or not 4 <= len(faqs) <= 8:
            errors.append("article_structure.faqs: expected 4-8 FAQs")

    release = data.get("release_plan")
    if isinstance(release, dict):
        for key in ["primary_source_type", "content_classification", "reviewers", "technical_requirements"]:
            require(release, key, "release_plan", errors)
        if not isinstance(release.get("reviewers"), list) or len(release.get("reviewers", [])) < 2:
            errors.append("release_plan.reviewers: expected at least medical and legal/regulatory roles")

    qa = data.get("qa")
    if isinstance(qa, dict):
        for key in QA_KEYS:
            item = require(qa, key, "qa", errors)
            if isinstance(item, dict):
                if item.get("status") not in QA_STATUS:
                    errors.append(f"qa.{key}.status: must be one of {sorted(QA_STATUS)}")
                require(item, "notes", f"qa.{key}", errors)

    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("record", type=Path)
    args = parser.parse_args()
    try:
        data = json.loads(args.record.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"FAIL: cannot read JSON: {exc}")
        return 2
    errors = validate(data)
    if errors:
        print(f"FAIL: {len(errors)} issue(s)")
        for error in errors:
            print(f"- {error}")
        return 1
    print("PASS: work record is structurally valid")
    return 0


if __name__ == "__main__":
    sys.exit(main())

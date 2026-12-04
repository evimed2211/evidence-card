# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/qa_gate.py —— 复用 pharma 技能包自带的确定性质检脚本作为收尾闸门

直接调用 skills/pharma_geo_optimizer/scripts/ 下的三个脚本：
  - validate_work_record.py   校验工作记录 JSON 结构
  - audit_article_batch.py    扫描成稿(md/docx)的违规词/占位符/夸大宣传
  - audit_batch_governance.py 治理审核（实体/引用/信道/受限产品），需 policy

这些脚本是“筛查闸门”而非医学/法务审核，其命中项交由上层与人工复核。
"""

from __future__ import annotations

import subprocess
import sys
from typing import Dict, Optional

from loggers import logger
from services.pharma_optimizer.context import get_context


def _run(cmd: list) -> Dict:
    logger.info(f"[PharmaQA] 执行: {' '.join(cmd)}")
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        return {
            "returncode": proc.returncode,
            "passed": proc.returncode == 0,
            "stdout": proc.stdout.strip(),
            "stderr": proc.stderr.strip(),
        }
    except Exception as e:  # noqa: BLE001
        logger.error(f"[PharmaQA] 脚本执行失败: {e}")
        return {"returncode": -1, "passed": False, "stdout": "", "stderr": str(e)}


def validate_work_record(record_path: str) -> Dict:
    ctx = get_context()
    script = f"{ctx.scripts_dir}/validate_work_record.py"
    return _run([sys.executable, script, record_path])


def audit_article(path: str, *, approved_phrases: Optional[str] = None, strict: bool = False) -> Dict:
    """path 可以是单个 md/docx 文件，也可以是目录。"""
    ctx = get_context()
    script = f"{ctx.scripts_dir}/audit_article_batch.py"
    cmd = [sys.executable, script, path]
    if approved_phrases:
        cmd += ["--approved-repeated-phrases", approved_phrases]
    if strict:
        cmd.append("--strict")
    return _run(cmd)


def audit_governance(path: str, policy_path: Optional[str], *, strict: bool = False) -> Dict:
    """治理审核需要 policy JSON；未提供则跳过。"""
    if not policy_path:
        return {"skipped": True, "reason": "未提供 batch-governance-policy.json，跳过治理审核"}
    ctx = get_context()
    script = f"{ctx.scripts_dir}/audit_batch_governance.py"
    cmd = [sys.executable, script, path, "--policy", policy_path]
    if strict:
        cmd.append("--strict")
    return _run(cmd)

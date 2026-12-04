# -*- coding: utf-8 -*-
# @Time    : 20.07.2026
# @File    : evimed_api.py.py
# @Software: PyCharm

"""
evimed_api.py - Description of the file/module
"""

# evimed_api.py
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import os

import requests
from requests.adapters import HTTPAdapter
from urllib.parse import quote
from loggers import logger
import logging
from services.trace_logger import global_trace_logger
from config import CARD_API_URL, MEDICINE_BASE_URL
from typing import Optional, List, Dict, Any, Iterable


# 全局 Session 对象，保留连接池复用能力，替代原有的 self.session
session = requests.Session()
_adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
session.mount("http://", _adapter)
session.mount("https://", _adapter)
# 全局默认超时时间，替代原有的 self.timeout
DEFAULT_TIMEOUT = 300
_PAPER_INFO_MAX_WORKERS = max(1, int(os.getenv("PAPER_INFO_MAX_WORKERS", "12")))

def get_evidence(
    query: str,
    type_str: str = "paper;guide;clinicalTrials;instructions",
    timeout: int = DEFAULT_TIMEOUT
) -> Optional[Dict[str, Any]]:
    """
    拉取证据列表：GET /medicine-api/questions/evidenceForApi?query=...&type=...
    """
    base_url = MEDICINE_BASE_URL.rstrip("/")
    url = f"{base_url}/medicine-api/questions/evidenceForApi"
    params = {"query": query, "type": type_str}
    try:
        # 直接使用全局 session
        resp = session.get(url, params=params, timeout=timeout)
        if resp.status_code == 200:
            return resp.json()
        logger.error(f"[Medicine API] get_evidence 失败: status={resp.status_code}, text={resp.text}")
    except Exception as e:
        logger.exception(f"[Medicine API] get_evidence 请求异常: {e}")
    return None

def get_evidence_for_zhuanti(
    title: str,
    page_size: int = 1,
    timeout: int = DEFAULT_TIMEOUT
) -> List[Dict[str, Any]]:
    """
    获取深度研究报告：GET /medicine-api/questions/evidenceForZhuanTi?title=...&pageSize=1
    """
    base_url = MEDICINE_BASE_URL.rstrip("/")
    url = f"{base_url}/medicine-api/questions/evidenceForZhuanTi"
    params = {"title": title, "pageSize": page_size}
    try:
        resp = session.get(url, params=params, timeout=timeout)
        if resp.status_code == 200:
            data = resp.json()
            if isinstance(data, list):
                return data
            elif isinstance(data, dict):
                return data.get("data", []) or []
    except Exception as e:
        logger.warning(f"[Medicine API] get_evidence_for_zhuanti 请求异常: {e}")
    return []

def get_paper_info(
    paper_id: Any,
    timeout: int = DEFAULT_TIMEOUT,
    *,
    http_session: Optional[requests.Session] = None,
) -> Optional[Dict[str, Any]]:
    """
    获取单篇文献的元数据：GET /medicine-api/ai-overview-api/paper-info?paperId=...
    """
    if not paper_id:
        return None
    base_url = MEDICINE_BASE_URL.rstrip("/")
    url = f"{base_url}/medicine-api/ai-overview-api/paper-info"
    params = {"paperId": str(paper_id)}
    client = session if http_session is None else http_session
    try:
        resp = client.get(url, params=params, timeout=timeout)
        if resp.status_code == 200:
            res_json = resp.json()
            if res_json.get("code") == 200 or res_json.get("success"):
                return res_json.get("data")
            return res_json
    except Exception as e:
        logger.warning(f"[Medicine API] get_paper_info 异常 paperId={paper_id}: {e}")
    return None


def get_paper_infos(paper_ids: Iterable[str]) -> Dict[str, Optional[Dict[str, Any]]]:
    unique_ids = dict.fromkeys(paper_ids)
    if len(unique_ids) <= 1:
        return {paper_id: get_paper_info(paper_id) for paper_id in unique_ids}

    pending = deque(unique_ids)
    cookies = session.cookies.copy()

    def fetch_papers() -> Dict[str, Optional[Dict[str, Any]]]:
        fetched = {}
        with requests.Session() as client:
            client.cookies.update(cookies)
            while True:
                try:
                    paper_id = pending.popleft()
                except IndexError:
                    return fetched
                fetched[paper_id] = get_paper_info(paper_id, http_session=client)

    papers = {}
    worker_count = min(_PAPER_INFO_MAX_WORKERS, len(unique_ids))
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        workers = [executor.submit(fetch_papers) for _ in range(worker_count)]
        for worker in workers:
            papers.update(worker.result())
    return papers

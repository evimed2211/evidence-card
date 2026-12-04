"""
qwen3-4B 向量生成工具（远程 HTTP 接口）。

通过 GET 请求调用线上 qwen3-4B embedding 服务，返回 2560 维、已 L2 归一化的向量，
供聚类和相似度检索使用。接口形态：
    GET {EMBEDDING_URL}?user_input=<文本>
    响应体为逗号分隔的浮点数文本，如 "0.01,-0.02,..."（2560 个）。

关键约束：
  - 接口一次只接受一条文本，故批量向量化用线程池并发发起单条请求。
  - GET 把文本放在 query string，URL 编码后中文约 3 倍膨胀，受服务端（Nginx 默认 8192 字节）
    URL 长度限制。发送前按字节上限截断文本，避免请求被拒。
  - 接口返回的向量已归一化（实测模长≈1.0），故本模块不再重复归一化。

配置（环境变量）：
  EMBEDDING_URL         必填，完整接口地址（含 https:// 与路径）
  EMBEDDING_CONCURRENCY 可选，批量并发线程数，默认 5
  EMBEDDING_TIMEOUT     可选，单次请求超时（秒），默认 60
"""

import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache

import numpy as np
import requests
import urllib3
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

# 接口使用自签名证书，requests verify=False 会触发 InsecureRequestWarning，此处关闭告警
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
from loggers import logger
from config import EMBEDDING_URL

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

# 批量向量化的并发线程数（网络 I/O 密集，多线程可提升吞吐；先保守设 5，避免打爆接口）
EMBEDDING_CONCURRENCY = 5
# 单次请求超时（秒）
EMBEDDING_TIMEOUT = 60

# 向量维度（qwen3-4B 输出 2560 维），用于校验响应是否完整
EMBEDDING_DIM: int = 2560

# URL 编码后 query string 的安全字节上限（Nginx 默认 8192，预留协议头空间）
SAFE_BYTE_LIMIT: int = 7800


# ---------------------------------------------------------------------------
# 连接复用
# ---------------------------------------------------------------------------

@lru_cache(maxsize=1)
def _get_session() -> requests.Session:
    """复用同一 Session（连接池），避免每次请求重建 TCP/TLS 连接。"""
    if not EMBEDDING_URL:
        raise ValueError("EMBEDDING_URL 未配置")
    return requests.Session()


# ---------------------------------------------------------------------------
# 文本截断：确保 URL 编码后不超过服务端字节上限
# ---------------------------------------------------------------------------

def _encoded_byte_length(text: str) -> int:
    """计算 text 作为 user_input 参数、URL 编码后的字节数。"""
    return len(urllib.parse.urlencode({"user_input": text}))


def _truncate_to_byte_limit(text: str) -> str:
    """
    按 URL 编码后的字节数截断文本，使其不超过 SAFE_BYTE_LIMIT。

    中文经 UTF-8 + URL 编码后约膨胀 3 倍（1 字 → 9 字节），直接按字符数截断不可靠，
    这里循环按比例收缩到安全范围，尽量保留更多文本。
    """
    if _encoded_byte_length(text) <= SAFE_BYTE_LIMIT:
        return text

    # 按当前膨胀比例估算安全字符数，逐步收缩（最多几次即可收敛）
    truncated = text
    while truncated and _encoded_byte_length(truncated) > SAFE_BYTE_LIMIT:
        ratio = SAFE_BYTE_LIMIT / _encoded_byte_length(truncated)
        # 每次留 5% 余量，避免边界反复
        new_len = max(1, int(len(truncated) * ratio * 0.95))
        if new_len >= len(truncated):
            new_len = len(truncated) - 1
        truncated = truncated[:new_len]

    logger.warning(
        "文本过长已截断：原始 %d 字 -> 截断后 %d 字（编码 %d 字节）",
        len(text), len(truncated), _encoded_byte_length(truncated),
    )
    return truncated


# ---------------------------------------------------------------------------
# 单条向量请求（含重试）
# ---------------------------------------------------------------------------

_RETRYABLE = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
)


@retry(
    retry=retry_if_exception_type(_RETRYABLE),
    wait=wait_exponential(multiplier=1, min=2, max=20),
    stop=stop_after_attempt(3),
    reraise=True,
)
def _request_vector(text: str) -> list[float]:
    """
    调用接口获取单条文本的向量。仅在网络类错误时重试。

    Returns:
        2560 维向量。

    Raises:
        任意异常表示获取失败（网络错误重试后仍失败，或响应格式/维度异常）。
    """
    resp = _get_session().get(
        EMBEDDING_URL,
        params={"user_input": text},
        verify=False,
        timeout=EMBEDDING_TIMEOUT,
    )
    resp.raise_for_status()

    vector_str = resp.text.strip()
    if not vector_str:
        raise ValueError("接口返回空响应")

    vector = [float(x) for x in vector_str.split(",")]
    if len(vector) != EMBEDDING_DIM:
        raise ValueError(f"向量维度异常：期望 {EMBEDDING_DIM}，实际 {len(vector)}")
    return vector


def _embed_one_safe(text: str) -> list[float] | None:
    """
    生成单条向量，失败时返回 None（不抛出），供批量并发场景逐条跳过。

    发送前先按字节上限截断文本，避免超长请求被服务端拒绝。
    """
    text = _truncate_to_byte_limit(text or "")
    try:
        return _request_vector(text)
    except Exception as e:
        logger.error("获取向量失败，跳过该条：%s", e)
        return None


# ---------------------------------------------------------------------------
# 对外接口（保持与原本地模型版本一致的函数签名）
# ---------------------------------------------------------------------------
from concurrent.futures import ThreadPoolExecutor

def embed_texts(texts: list[str]) -> list[list[float] | None]:
    """
    批量生成文本向量（已由接口 L2 归一化）。

    用线程池并发发起单条请求。返回列表与输入**等长且顺序一致**，
    某条失败时该位置为 None，由调用方跳过（不写入 embedding 字段）。

    Args:
        texts: 文本列表。

    Returns:
        长度等于 texts 的列表，每项为 2560 维向量或 None（该条失败）。
    """
    if not texts:
        return []

    # 使用 with 语法，将线程池生命周期限制在函数调用内部，用完即毁，与解释器全局生命周期脱钩
    with ThreadPoolExecutor(max_workers=10) as executor:  # max_workers 保持与你原先全局设定的数量一致即可
        return list(executor.map(_embed_one_safe, texts))


def embed_single(text: str) -> list[float]:
    """
    生成单条文本向量（已 L2 归一化）。

    与 embed_texts 不同，此函数供查询/去重等场景使用，失败时**抛出异常**，
    由调用方的 try/except 决定跳过或降级（现有调用方均已处理）。

    Raises:
        RuntimeError: 获取向量失败。
    """
    text = _truncate_to_byte_limit(text or "")
    try:
        return _request_vector(text)
    except Exception as e:
        raise RuntimeError(f"获取向量失败: {e}") from e


def cosine_similarity_matrix(embeddings: list[list[float]]) -> np.ndarray:
    """
    计算余弦相似度矩阵。

    向量已归一化时，点积即为余弦相似度；此处仍做一次归一化以保证健壮性
    （兼容传入未归一化向量的情况）。

    Args:
        embeddings: N 条向量。

    Returns:
        shape (N, N) 的相似度矩阵，值域 [-1, 1]。
    """
    arr = np.array(embeddings, dtype=np.float32)
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    norms = np.where(norms == 0, 1e-9, norms)  # 防止除零
    normalized = arr / norms
    return normalized @ normalized.T


def top_k_similar(
    query_embedding: list[float],
    candidate_embeddings: list[list[float]],
    k: int = 5,
    threshold: float = 0.0,
) -> list[tuple[int, float]]:
    """
    在候选向量中找 top-k 最相似的。

    Returns:
        [(index, similarity), ...] 按相似度降序排列，仅保留 >= threshold 的结果。
    """
    if not candidate_embeddings:
        return []

    query = np.array(query_embedding, dtype=np.float32)
    query = query / (np.linalg.norm(query) + 1e-9)

    candidates = np.array(candidate_embeddings, dtype=np.float32)
    norms = np.linalg.norm(candidates, axis=1, keepdims=True)
    norms = np.where(norms == 0, 1e-9, norms)
    candidates = candidates / norms

    scores = candidates @ query  # shape: (N,)
    top_indices = np.argsort(scores)[::-1][:k]

    return [
        (int(idx), float(scores[idx]))
        for idx in top_indices
        if scores[idx] >= threshold
    ]
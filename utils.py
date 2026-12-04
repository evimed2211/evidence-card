import re
import json
import urllib3
import urllib.parse
import requests
import socket
import httpx
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Iterator
from loggers import logger
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential
from openai import OpenAI, AsyncOpenAI
from config import ( LLM_API_KEY, LLM_BASE_URL, LLM_MODEL_DEFAULT, EMBEDDING_URL )

"""
utils.py 公共方法文件
"""

# 屏蔽 requests verify=False 引起的警告
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


# ================= 大模型调用 =================
def _keepalive_socket_options():
    """
    TCP keepalive：连接空闲 10s 后每 10s 发一个保活包。
    背景（实测）：服务器出口 NAT/防火墙会回收约 40s 无数据往来的 TCP 连接且不通知两端，
    非流式请求生成超过 40s 就永远收不到响应，表现为 APITimeoutError。
    16000 token(39s) 成功、18000 token(42s) 必挂；开启 keepalive 后 20000 token(47s) 正常。
    """
    opts = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    if hasattr(socket, "TCP_KEEPIDLE"):  # Linux
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 10))
    elif hasattr(socket, "TCP_KEEPALIVE"):  # macOS
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, 10))
    if hasattr(socket, "TCP_KEEPINTVL"):
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10))
    if hasattr(socket, "TCP_KEEPCNT"):
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 6))
    return opts


def make_openai_client(timeout: float = 120.0, api_key: str = None, base_url: str = None, **kwargs) -> OpenAI:
    """同步 OpenAI 客户端（带 TCP keepalive）。建议配合 with 使用，用完自动释放连接。"""
    return OpenAI(
        api_key=api_key or LLM_API_KEY,
        base_url=base_url or LLM_BASE_URL,
        timeout=timeout,
        http_client=httpx.Client(
            transport=httpx.HTTPTransport(socket_options=_keepalive_socket_options()),
            timeout=timeout,
        ),
        **kwargs,
    )


def make_async_openai_client(timeout: float = 120.0, api_key: str = None, base_url: str = None, **kwargs) -> AsyncOpenAI:
    """异步 OpenAI 客户端（带 TCP keepalive）。建议配合 async with 使用，用完自动释放连接。"""
    return AsyncOpenAI(
        api_key=api_key or LLM_API_KEY,
        base_url=base_url or LLM_BASE_URL,
        timeout=timeout,
        http_client=httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(socket_options=_keepalive_socket_options()),
            timeout=timeout,
        ),
        **kwargs,
    )


def make_async_httpx_client(timeout: float = 120.0, **kwargs) -> httpx.AsyncClient:
    """普通异步 HTTP 客户端（带 TCP keepalive），用于长时间等待响应的第三方接口"""
    return httpx.AsyncClient(
        transport=httpx.AsyncHTTPTransport(socket_options=_keepalive_socket_options()),
        timeout=timeout,
        **kwargs,
    )


# 调用大模型接口（支持 Qwen 和 DeepSeek）
# 非流式输出
# 根据传入的 model 名称自动路由到对应的接口，并处理各自的特殊参数。
def call_llm(system_prompt, user_prompt, model=LLM_MODEL_DEFAULT, temperature=0.1, enable_search=False, enable_thinking=False, reasoning_effort="high",
             timeout: float = 120.0, max_retries=None):
    """
    :param timeout: 单次请求超时（秒），默认 120，与改动前一致
    :param max_retries: OpenAI SDK 自动重试次数；None = SDK 默认（2 次，与改动前一致）。
                        长输出场景（如 Word 优化）建议传 0，由调用方自己决定哪些错误值得重试，
                        否则一次超时会被 SDK 静默重试成 3 倍耗时。
    """

    # 1. 根据模型名称前缀，路由不同的配置
    model_lower = model.lower()
    api_key = LLM_API_KEY
    base_url = LLM_BASE_URL

    if "qwen" in model_lower:
        provider = "qwen"
    elif "deepseek" in model_lower:
        provider = "deepseek"
    else:
        raise ValueError(f"暂不支持或未识别的模型: {model}")

    # 2. 初始化 OpenAI 客户端（带 TCP keepalive）
    client_kwargs = {"max_retries": max_retries} if max_retries is not None else {}
    client = make_openai_client(timeout=timeout, api_key=api_key, base_url=base_url, **client_kwargs)

    # 3. 构造基础的请求参数
    kwargs = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": temperature,
    }

    # 4. 根据模型厂商差异化构建
    extra_body = {}  # 修复：将 extra_body 提前到分支外初始化

    if provider == "qwen":
        if enable_search:
            extra_body["enable_search"] = True
        # 兼容 qwq 等模型
        if enable_thinking:
            extra_body["enable_thinking"] = True

    elif provider == "deepseek":
        if enable_search:
            extra_body["enable_search"] = True

        # DeepSeek V4 默认开启思考模式；未显式开启时主动传入 disabled 避免辅助任务长时间思考
        if enable_thinking:
            kwargs["reasoning_effort"] = reasoning_effort
            extra_body["thinking"] = {"type": "enabled"}
        elif model_lower.startswith("deepseek-v4"):
            extra_body["thinking"] = {"type": "disabled"}

    # 统一将 extra_body 塞入 kwargs
    if extra_body:
        kwargs["extra_body"] = extra_body

    # 5. 发起请求并返回结果
    try:
        logger.info(f"[LLM调用] 开始请求模型 {model}，temperature={temperature}")
        with client:
            completion = client.chat.completions.create(**kwargs)
        result = completion.choices[0].message.content
        logger.info(f"[LLM调用] 模型响应成功，返回内容长度={len(result)}")
        return result
    except Exception as e:
        logger.error(f"[LLM调用] 请求失败: {e}")
        raise


# 调用大模型接口（支持 Qwen 和 DeepSeek）
# 流式输出
# 根据传入的 model 名称自动路由到对应的接口，并处理各自的特殊参数。
def call_llm_stream(system_prompt, user_prompt, model=LLM_MODEL_DEFAULT, temperature=0.1, enable_search=False, enable_thinking=False, reasoning_effort="high") -> Iterator[str]:

    # 1. 根据模型名称前缀，路由不同的配置
    model_lower = model.lower()

    api_key = LLM_API_KEY
    base_url = LLM_BASE_URL

    if "qwen" in model_lower:
        provider = "qwen"
    elif "deepseek" in model_lower:
        provider = "deepseek"
    else:
        raise ValueError(f"暂不支持或未识别的模型: {model}")

    # 2. 初始化 OpenAI 客户端（带 TCP keepalive）
    client = make_openai_client(timeout=120.0, api_key=api_key, base_url=base_url)

    # 3. 构造基础的请求参数 (增加 "stream": True)
    kwargs = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": temperature,
        "stream": True,  # 开启流式输出
    }

    # 4. 根据模型厂商差异化构建 extra_body
    if provider == "qwen":
        extra_body = {}
        if enable_search:
            extra_body["enable_search"] = True
        # 兼容你示例中 Qwen 也需要 enable_thinking 的情况（如 qwq 模型）
        if enable_thinking:
            extra_body["enable_thinking"] = True

        if extra_body:
            kwargs["extra_body"] = extra_body

    elif provider == "deepseek":
        # DeepSeek V4 默认开启思考模式；未显式开启时主动传入 disabled
        if enable_thinking:
            kwargs["reasoning_effort"] = reasoning_effort
            kwargs["extra_body"] = {"thinking": {"type": "enabled"}}
        elif model_lower.startswith("deepseek-v4"):
            kwargs["extra_body"] = {"thinking": {"type": "disabled"}}

    # 5. 发起请求并流式 yielding
    with client:
        stream = client.chat.completions.create(**kwargs)
        for chunk in stream:
            if not chunk.choices:
                continue
            content = chunk.choices[0].delta.content
            if content:
                yield content


# 调用大模型接口（支持 Qwen 和 DeepSeek）
# 非流式输出、异步
# 根据传入的 model 名称自动路由到对应的接口，并处理各自的特殊参数。
async def call_llm_async( system_prompt, user_prompt, model=LLM_MODEL_DEFAULT, temperature=0.1, enable_search=False, enable_thinking=False, reasoning_effort="high"):
    # 1. 根据模型名称前缀，路由不同的配置
    model_lower = model.lower()

    api_key = LLM_API_KEY
    base_url = LLM_BASE_URL

    if "qwen" in model_lower:
        provider = "qwen"
    elif "deepseek" in model_lower:
        provider = "deepseek"
    else:
        raise ValueError(f"暂不支持或未识别的模型: {model}")

    # 2. 初始化异步客户端 AsyncOpenAI（带 TCP keepalive）
    client = make_async_openai_client(timeout=120.0, api_key=api_key, base_url=base_url)

    # 3. 构造基础的请求参数
    kwargs = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": temperature,
    }

    # 4. 根据模型厂商差异化构建 extra_body
    if provider == "qwen":
        extra_body = {}
        if enable_search:
            extra_body["enable_search"] = True
        # 兼容你示例中 Qwen 也需要 enable_thinking 的情况（如 qwq 模型）
        if enable_thinking:
            extra_body["enable_thinking"] = True

        if extra_body:
            kwargs["extra_body"] = extra_body

    elif provider == "deepseek":
        # DeepSeek V4 默认开启思考模式；未显式开启时主动传入 disabled
        if enable_thinking:
            kwargs["reasoning_effort"] = reasoning_effort
            kwargs["extra_body"] = {"thinking": {"type": "enabled"}}
        elif model_lower.startswith("deepseek-v4"):
            kwargs["extra_body"] = {"thinking": {"type": "disabled"}}

    # 5. 发起异步请求并返回结果 (注意使用 await)
    async with client:
        completion = await client.chat.completions.create(**kwargs)
    return completion.choices[0].message.content


# ================= JSON 工具 =================
def extract_json_from_text(text):
    """从大模型返回文本中提取 JSON 对象（防止 ```json 外壳干扰）"""
    match = re.search(r'\{.*\}', text, re.DOTALL)
    if match:
        try:
            return json.loads(match.group(0))
        except json.JSONDecodeError:
            pass
    return {}


def extract_json_array_from_text(text):
    """从大模型返回文本中提取 JSON 数组"""
    match = re.search(r'\[.*\]', text, re.DOTALL)
    if match:
        try:
            result = json.loads(match.group(0))
            if isinstance(result, list):
                return result
        except json.JSONDecodeError:
            pass
    return []


# ================= 向量化 =================
# 远程 embedding 接口（qwen3-4B）：GET {EMBEDDING_URL}?user_input=<文本>，
# 响应是逗号分隔的 2560 个浮点数，已 L2 归一化。全项目只走这里取向量。
#   · 文本放在 query string 里，URL 编码后中文约膨胀 9 倍，受 Nginx 8192 字节限制：
#     超过 EMBEDDING_SAFE_BYTES 时按字节截断（保留开头）后再请求。
#   · 网络错误（超时、连不上）重试，最多 3 次；其他错误直接算失败。
#   · 接口一次只收一条文本，批量用线程池并发发单条请求。
EMBEDDING_DIM = 2560
EMBEDDING_SAFE_BYTES = 7800
EMBEDDING_TIMEOUT = 60
EMBEDDING_BATCH_WORKERS = 10

_embedding_session = requests.Session()


def _embedding_bytes(text: str) -> int:
    """text 作为 user_input 参数 URL 编码后的字节数"""
    return len(urllib.parse.urlencode({"user_input": text}))


def _truncate_for_embedding(text: str) -> str:
    if _embedding_bytes(text) <= EMBEDDING_SAFE_BYTES:
        return text
    truncated = text
    while truncated and _embedding_bytes(truncated) > EMBEDDING_SAFE_BYTES:
        new_len = int(len(truncated) * EMBEDDING_SAFE_BYTES / _embedding_bytes(truncated) * 0.95)
        truncated = truncated[:min(max(1, new_len), len(truncated) - 1)]
    logger.warning(f"向量文本过长已截断：{len(text)} 字 -> {len(truncated)} 字")
    return truncated


@retry(
    retry=retry_if_exception_type((requests.exceptions.Timeout, requests.exceptions.ConnectionError)),
    wait=wait_exponential(multiplier=1, min=2, max=20),
    stop=stop_after_attempt(3),
    reraise=True,
)
def _request_vector(text: str) -> list:
    resp = _embedding_session.get(EMBEDDING_URL, params={"user_input": text},
                                  verify=False, timeout=EMBEDDING_TIMEOUT)
    resp.raise_for_status()
    body = resp.text.strip()
    if not body:
        raise ValueError("接口返回空响应")
    vector = [float(x) for x in body.split(",")]
    if len(vector) != EMBEDDING_DIM:
        raise ValueError(f"向量维度异常：期望 {EMBEDDING_DIM}，实际 {len(vector)}")
    return vector


def vector_4b(text: str) -> list:
    """取单条文本的向量；失败返回 []，调用方判空降级。"""
    if not EMBEDDING_URL:
        logger.error("获取向量失败：EMBEDDING_URL 未配置")
        return []
    try:
        return _request_vector(_truncate_for_embedding(text or ""))
    except Exception as e:
        logger.error(f"获取向量失败: {e}")
        return []


def vector_4b_batch(texts: list) -> list:
    """
    批量取向量（线程池并发）。返回与 texts 等长、顺序一致的列表，
    失败的位置是 None（不是 []），调用方据此跳过、不写空向量。
    """
    if not texts:
        return []
    with ThreadPoolExecutor(max_workers=EMBEDDING_BATCH_WORKERS) as pool:
        return [vec or None for vec in pool.map(vector_4b, texts)]

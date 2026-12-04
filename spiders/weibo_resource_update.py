"""
@File    ：weibo_resource_update.py
@Author  ：ChenRan
@Date    ：2026/8/31 星期一 11:33

微博采集资源（headers / cookies）刷新。

对外只暴露 update_weibo_resource()，由调度器（crawler_scheduler.py）定时调用。
注意：本模块使用 DrissionPage 启动真实 Chromium，属于重操作，
不要并发调用（调度任务需 max_instances=1）。
"""
import sys
import time
from loggers import logger
from DrissionPage import ChromiumPage, ChromiumOptions
from services.mongodb import craw_resource_collection


# 微博在资源表中的 source_id
WEIBO_SOURCE_ID = "4"
# 验证 cookie 用的搜索页：服务端渲染（SSR），微博卡片直接在 HTML 里，无需等 SPA 渲染
SEARCH_URL = "https://s.weibo.com/weibo?q=%E5%BE%AE%E5%8D%9A"  # q=微博


def update_weibo_resource(source_id: str = WEIBO_SOURCE_ID) -> dict:
    """刷新资源表中指定 source_id 的全部微博资源。

    逐条刷新，单条失败不影响其余资源；失败的资源会写回 error 状态并累加 error_times。

    Returns:
        dict: {"total": 总数, "success": 成功数, "failed": 失败数}
    """
    resources = list(craw_resource_collection.find({"source_id": source_id}))
    total = len(resources)
    success = 0
    failed = 0

    if not total:
        logger.warning("[资源更新]-[微博]-[未找到资源]-[source_id=%s]", source_id)
        return {"total": 0, "success": 0, "failed": 0}

    logger.info("[资源更新]-[微博]-[开始刷新]-[共 %s 条]", total)

    for rs in resources:
        _id = rs["_id"]
        try:
            _refresh_one_resource(rs)
            success += 1
        except Exception as exc:
            failed += 1
            logger.error("[资源更新]-[微博]-[%s]-[刷新失败]: %s", _id, exc, exc_info=True)
            craw_resource_collection.update_one(
                {"_id": _id},
                {
                    "$set": {"status": "error", "updated_time": int(time.time() * 1000)},
                    "$inc": {"error_times": 1},
                },
            )

    logger.info(
        "[资源更新]-[微博]-[完成]-[成功 %s / 失败 %s / 共 %s]",
        success,
        failed,
        total,
    )
    return {"total": total, "success": success, "failed": failed}


def _to_cookie_dict(cookies) -> dict:
    """把 DrissionPage 返回的 cookie 列表转成 {name: value} 字典。

    列表元素形如 {'name': 'SUB', 'value': 'xxx', 'domain': '.weibo.com', ...}，
    采集端（requests）只需要 {name: value}。
    """
    result = {}
    for c in cookies:
        name = c.get("name")
        if name:
            result[name] = c.get("value", "")
    return result


def _to_cookie_list(cookie_dict: dict, domain: str = ".weibo.com") -> list:
    """把 {name: value} 转成带 domain 的 cookie 列表，便于 get 前直接注入浏览器。

    带上 domain 后无需先访问其它页面，首个请求就能带上 cookie。
    """
    return [
        {"name": k, "value": v, "domain": domain, "path": "/"}
        for k, v in (cookie_dict or {}).items()
    ]


# 采集端（requests）不需要、且会与其它参数冲突或由 requests 自动生成的请求头
_DROP_HEADER_KEYS = {"cookie", "host", "content-length"}


def _clean_request_headers(headers: dict) -> dict:
    """清洗抓包得到的请求头，转成采集端可直接用的 {name: value} 字典。

    - 剔除 HTTP/2 伪头（:authority / :method / :path / :scheme）——浏览器走 HTTP/2 才有，
      requests 走 HTTP/1.1 不允许头名带 ':'，否则报 InvalidHeader；
    - 剔除 cookie（单独用 cookies 字段管理，避免与 requests 的 cookies 参数冲突）；
    - 剔除 host / content-length（由 requests 自动生成）。
    """
    result = {}
    for k, v in dict(headers or {}).items():
        if k.startswith(":"):
            continue
        if k.lower() in _DROP_HEADER_KEYS:
            continue
        result[k] = v
    return result


def _refresh_one_resource(rs: dict) -> None:
    """刷新单条微博资源的 cookies / headers。

    访问服务端渲染的搜索页 s.weibo.com/weibo?q=微博，用 .card-wrap 卡片数量判断
    cookie 是否有效，并取刷新后的 cookie。失败时抛出异常，由 update_weibo_resource()
    统一记录并写回 error 状态。
    """
    _id = rs["_id"]  # weibo_web_001
    logger.info("[资源更新]-[微博]-[%s]", _id)
    headers_old = rs["headers"]
    cookies_old = rs["cookies"]

    co = ChromiumOptions()
    co.set_argument("--headless=new")

    # 设置 User-Agent
    co.set_user_agent(
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36')

    # Linux服务器稳定性优化
    if sys.platform.startswith("linux"):
        # /dev/shm 默认过小，无头 Chromium 渲染时易崩，改用 /tmp
        co.set_argument("--disable-dev-shm-usage")
        co.set_argument("--disable-setuid-sandbox")
        # 注意：不要加 --single-process，它与 --headless=new 不兼容，
        # 会导致启动即崩溃（PageDisconnectedError: 与页面的连接已断开）

    # 其他优化参数
    co.set_argument('--disable-blink-features=AutomationControlled')
    co.set_argument('--no-sandbox')
    co.set_argument('--disable-gpu')
    co.set_argument('--window-size=1920,1080')

    page = ChromiumPage(co)

    # try/finally 确保无论成功失败，Chromium 一定被关闭，避免常驻服务进程泄漏
    try:
        # ---- get 前先注入 headers + cookies（cookie 带 domain，首个请求即带上）----
        if headers_old:
            page.set.headers(headers_old)
        if cookies_old:
            page.set.cookies(_to_cookie_list(cookies_old))

        # ---- 开监听抓搜索页主文档请求头，然后访问 ----
        page.listen.start(SEARCH_URL)
        page.get(SEARCH_URL)

        headers_new = None
        try:
            packet = page.listen.wait(timeout=12)
            if packet:
                # 采集端需要的是请求头(request headers)，并清洗掉伪头/cookie 等
                headers_new = _clean_request_headers(packet.request.headers)
        except Exception as e:
            logger.warning("[资源更新]-[微博]-[%s]-[抓包失败]: %s", _id, e)
        finally:
            page.listen.stop()

        # ---- 用搜索结果卡片数量判断 cookie 是否有效 ----
        card_count = len(page.eles('.card-wrap'))
        logger.info("[资源更新]-[微博]-[%s]-[搜索结果卡片数]: %s", _id, card_count)
        if card_count == 0:
            logger.error("[资源更新]-[微博]-[%s]-[无搜索结果，cookie 可能失效或被拦截]", _id)
            raise RuntimeError("搜索页无 .card-wrap 卡片，cookie 可能失效")

        logger.info("[资源更新]-[微博]-[%s]-[登录/cookie 有效]", _id)

        # cookies() 返回列表，采集端需要 {name: value} 字典
        cookies_new = _to_cookie_dict(page.cookies())

        # 抓包超时可能拿不到新 headers，此时回退旧 headers，避免把资源写坏
        if not headers_new:
            logger.warning("[资源更新]-[微博]-[%s]-[未抓到新 headers，沿用旧 headers]", _id)
            headers_new = headers_old

        craw_resource_collection.update_one(
            {'_id': _id},
            {'$set': {
                'headers': headers_new,
                'cookies': cookies_new,
                'status': 'active',
                'error_times': 0,
                'updated_time': int(time.time() * 1000),
            }}
        )

        logger.info("[资源更新]-[微博]-[%s]-[资源刷新成功]", _id)
    finally:
        page.quit()


if __name__ == "__main__":
    # 本地手动测试：python -m spiders.weibo_resource_update
    print(update_weibo_resource())
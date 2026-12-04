import asyncio
import json
import re
import time
import uuid
from datetime import datetime

from config import TZ_CST, MATERIAL_MAX_DOCS, MATERIAL_MIN_PER_KEYWORD
from services.mongodb import material_data_async_collection
from services.mongodb import medical_topic_async_collection
from services.trace_logger import log_trace, SYSTEM_MATERIAL
from utils import call_llm_async
from .db import redis
from .services import task_records
from .services.knowledge import Knowledge
from .utils import logger

knowledge_client = Knowledge()


class TaskInProgressError(Exception):
    """
    任务正在处理中，重复触发时抛出。

    独立于其他异常，便于调用方区分「任务已在跑」与「执行出错」两种情况：
    前者通常应静默跳过，后者需要记录与告警。
    """


async def get_task_cule(task_id):
    query = {
        'task_id': task_id,
        'generate_material_flag': {'$exists': 0},  # 处理过的应该排除
    }
    projection = {
        'core_points': 1,
    }
    cursor = medical_topic_async_collection.find(query, projection)
    cule_list = []
    async for doc in cursor:
        cule_list.append(doc)
    return cule_list, None


async def stop_task_cule(task_id):
    await medical_topic_async_collection.update_many(
        {
            'task_id': task_id,
        },
        {'$set': {
            'generate_material_flag': 1,
        }},
    )


async def get_other_cule(placeholder=None):
    query = {
        'task_id': {'$exists': 0},
        'generate_material_flag': {'$exists': 0},  # 处理过的应该排除
    }
    article_id_list = await medical_topic_async_collection.distinct('representative_article_id', query)

    try:
        query['representative_article_id'] = article_id_list[0]
    except IndexError:
        logger.info('暂无可用线索')
        return [], None
    projection = {
        'core_points': 1,
    }
    cursor = medical_topic_async_collection.find(query, projection)
    cule_list = []
    async for doc in cursor:
        cule_list.append(doc)
    return cule_list, article_id_list[0]


async def stop_other_cule(article_id):
    await medical_topic_async_collection.update_many(
        {
            'representative_article_id': article_id,
        },
        {'$set': {
            'generate_material_flag': 1,
        }},
    )


async def get_keywords(cule_list, task_keyword=''):
    core_points = [
        core.strip()
        for cule in cule_list
        for core in cule.get('core_points', [])
        if core.strip()
    ]
    core_points_text = '\n'.join([f"{i + 1}. {point}" for i, point in enumerate(core_points)])

    prompt = _prompt(core_points_text)
    response = await call_llm_async(system_prompt='', user_prompt=prompt)
    response_content_json = response
    try:
        keywords = json.loads(response_content_json)
        if isinstance(keywords, list):
            keywords = [kw.strip() for kw in keywords if kw.strip()]
        else:
            keywords = []
    except json.JSONDecodeError:
        match = re.search(r'\[([^]]+)]', response)
        if match:
            content = match.group(1)
            keywords = [kw.strip().strip('"').strip("'") for kw in content.split(',')]
        else:
            keywords = [kw.strip() for kw in re.split(r'[,，\n]', response) if kw.strip()]

    # 若传入了指定关键词，则保留在结果中（去重，放在首位）
    task_keyword = task_keyword.strip()
    if task_keyword and task_keyword not in keywords:
        keywords.insert(0, task_keyword)

    logger.info(f"生成的关键词: {keywords}")
    return keywords


def _prompt(core_points_text):
    prompt = (
        f'根据以下医学核心短语，生成3到5个用于文献检索的关键词。'
        f'要求：'
        f'1. 关键词需要概括核心短语的主要医学概念'
        f'2. 关键词要简洁明确，适合用于数据库检索'
        f'3. 返回格式为JSON数组，例如：["关键词1", "关键词2", "关键词3"]'
        f'核心短语：'
        f'{core_points_text}'
        f'请直接返回JSON数组，不要包含其他内容。'
    )
    return prompt


async def get_docs(keywords, task_id):
    """
    按关键词检索文献并入库为素材。

    Args:
        keywords: 关键词列表
        task_id: 任务ID

    Returns:
        tuple: (batch_id, doc_count)
            - batch_id: 本批次唯一标识
            - doc_count: 实际入库的文本块条数
    """
    batch_id = str(uuid.uuid4())
    date = time.time()
    # 文档统计用的时间字段（东八区 aware），同批次统一时间戳，供 docs_stats 聚合使用
    created_at = datetime.now(TZ_CST)
    user_id = None

    # 单批入库上限走 config.MATERIAL_MAX_DOCS（.env 可覆盖），不再写死 50。
    # 这个数决定本批最终能生成多少张卡片，测试时设成 1 就能快速跑完全链路。
    MAX_DOCS = MATERIAL_MAX_DOCS
    keyword_count = len(keywords) if keywords else 1
    # 每词下限同样受 MAX_DOCS 约束：MAX_DOCS=1 时只向接口要 1 条，
    # 不然会拉 10 条回来再截成 1 条，白等一次请求
    per_keyword_floor = min(MATERIAL_MIN_PER_KEYWORD, MAX_DOCS)
    per_keyword_limit = max(per_keyword_floor, MAX_DOCS // keyword_count)

    logger.info(
        f"关键词数量: {keyword_count}, 每个关键词检索: {per_keyword_limit} 条, "
        f"本批上限: {MAX_DOCS} 条"
    )

    buff_list = await _find(keywords, per_keyword_limit)

    # 二次筛选：去重后超过上限就只保留最相关的前 MAX_DOCS 条
    if len(buff_list) > MAX_DOCS:
        logger.info(f"检索到 {len(buff_list)} 条文献，截取前 {MAX_DOCS} 条最相关的")
        buff_list = buff_list[:MAX_DOCS]

    for i in range(len(buff_list)):
        data = {
            "batch_id": batch_id,
            "date": date,
            "created_at": created_at,
            "user_id": user_id,
        }
        if task_id is not None:
            data["task_id"] = task_id
        buff_list[i].update(data)
    logger.debug(len(buff_list))
    if buff_list:
        await material_data_async_collection.insert_many(buff_list)

    return batch_id, len(buff_list)


async def _find(keywords, count=10):
    """
    从正式服知识库检索文献，并将摘要按行拆分为文本块。

    每个关键词分别检索后按文献 id 去重合并（由 Knowledge.literatureMultiAsync
    内部完成），避免生僻词拼入同一 query 时把整组结果拖成空。
    检索失败或无结果时返回空列表，与旧的数据库检索无命中行为一致。

    Args:
        keywords: 关键词列表
        count: 单个关键词返回文献条数上限

    Returns:
        list: 文本块列表，每项含 id/doc_id/title/author/type/journal/year/text/process_status
    """
    try:
        docs = await knowledge_client.literatureMultiAsync(keywords, count)
    except Exception as e:
        logger.error(f'知识库检索失败: {e}')
        return []

    buff = []
    for doc in docs:
        data = {
            'id': str(uuid.uuid4()),
            'doc_id': doc.get('id', ''),
            'title': doc.get('title', ''),
            'author': ', '.join(doc.get('authors', [])),
            'type': ', '.join(doc.get('studyType', [])),
            'journal': doc.get('journal', ''),
            'year': doc.get('year', ''),
            "process_status": 0,
        }
        for block in doc.get('abstract', '').split('\n'):
            buff.append({**data, 'text': block})
    logger.debug(f'{len(buff)}')
    return buff


async def generate_material_async(task_id: str | None = None, task_keyword: str = '',
                                  extra_keywords: list[str] | None = None) -> dict:
    """
    生成素材：读取线索 -> 推演关键词 -> 检索知识库 -> 入库为素材。

    两种触发方式共用本函数，由 task_id 是否为 None 区分：
      - 被动触发：传入 task_id，按该 ID 检索线索
      - 主动触发：task_id 为 None，自主检索未归属任务的线索

    Args:
        task_id: 任务ID；为 None 时走主动挖掘分支
        task_keyword: 指定关键词，会被并入推演出的关键词列表首位
        extra_keywords: 额外检索词（定向选题方向任务的 search_terms）。
            有线索时并入推演出的关键词一起检索文献库；
            没有线索时不再直接 skipped，而是只用这些检索词检索文献库，保证方向任务有素材可用。
            不传则行为与改造前完全一致。

    Returns:
        dict: {task_id, batch_id, keywords, doc_count, status, duration}
            - batch_id: 本批次唯一标识，供调用方按批次检索素材；无线索时为 None
            - keywords: 实际用于检索的关键词列表
            - doc_count: 入库的文本块条数
            - status: 'success' 正常完成；'skipped' 无待处理线索，未做任何检索
            - duration: 耗时（秒）
        失败时不返回，直接抛出异常。

    Raises:
        TaskInProgressError: 该 task_id 正在处理中，本次触发未执行
        Exception: 任务执行失败时原样抛出，由调用方处理
    """
    # 抢锁置于主 try 之外：抢锁失败说明锁为他人持有，
    # 若进入主 try 则 finally 会释放他人的锁，反而破坏正在运行的任务。
    #
    # 单独 try 抢锁本身的异常：SET NX 可能已在 Redis 服务端生效，却因网络/连接
    # 等原因在客户端读响应时抛异常。此时锁已写入却无人持有（本函数尚未进入主
    # try，finally 不会执行），会残留为「孤儿锁」阻塞后续任务。故在抢锁异常时
    # 补一次 release 兜底，再原样抛出，避免锁泄漏。
    try:
        acquired = await redis.task_lock.acquire(task_id)
    except Exception:
        # 抢锁过程出错：无法确定锁是否已写入，主动释放一次以防残留，再抛出
        try:
            await redis.task_lock.release(task_id)
        except Exception as release_err:
            logger.error(f'{task_id} 抢锁异常后兜底释放锁失败: {release_err}')
        raise

    if not acquired:
        raise TaskInProgressError(f'任务 {task_id} 正在处理中')

    success = False
    start_datetime = datetime.now(TZ_CST)
    try:
        if task_id is not None:
            get_cule = get_task_cule
            stop_cule = stop_task_cule
        else:
            get_cule = get_other_cule
            stop_cule = stop_other_cule

        # 记录任务开始
        await redis.task_stats.record_start(task_id)
        cule_list, cule_id = await get_cule(task_id)

        extra = []
        for kw in (extra_keywords or []):
            kw = (kw or '').strip()
            if kw and kw not in extra:
                extra.append(kw)

        def _preview_keywords(kws: list[str], limit: int = 4) -> str:
            shown = [str(k).strip() for k in kws if str(k).strip()]
            if len(shown) <= limit:
                return "、".join(shown)
            return f"{'、'.join(shown[:limit])} 等 {len(shown)} 个词"

        if not cule_list and extra:
            # 方向任务没有线索（网页检索无果 / 挖掘为空）：直接用方向检索词检索文献库
            logger.info(f'{task_id} 无待处理线索，改用方向检索词检索文献库: {extra}')
            keywords = extra
            log_trace(
                task_id, SYSTEM_MATERIAL,
                f"正在按方向检索词（{_preview_keywords(keywords)}）检索医学文献库...",
            )
            batch_id, doc_count = await get_docs(keywords, task_id)
            log_trace(
                task_id, SYSTEM_MATERIAL,
                f"文献素材准备完成，共入库 {doc_count} 条素材" if doc_count > 0 else "医学文献库未检索到匹配素材，将转入后续兜底流程",
            )
            logger.info(f'{task_id} end（方向检索词直检）')
            success = True
            return {
                'task_id': task_id,
                'batch_id': batch_id,
                'keywords': keywords,
                'doc_count': doc_count,
                'status': 'success',
                'duration': (datetime.now(TZ_CST) - start_datetime).total_seconds(),
            }

        if not cule_list:
            # 无线索可处理：不调大模型、不打知识库接口，直接以空批次结束。
            # 主动挖掘无数据时属正常状态，故计为成功，避免污染失败率统计。
            logger.info(f'{task_id} 无待处理线索，跳过本次生成')
            log_trace(task_id, SYSTEM_MATERIAL, "当前无新增医学线索，跳过文献素材构建")
            success = True
            return {
                'task_id': task_id,
                'batch_id': None,
                'keywords': [],
                'doc_count': 0,
                'status': 'skipped',
                'duration': (datetime.now(TZ_CST) - start_datetime).total_seconds(),
            }

        log_trace(
            task_id, SYSTEM_MATERIAL,
            f"正在结合 {len(cule_list)} 条医学线索提炼文献检索词...",
        )
        keywords = await get_keywords(cule_list, task_keyword)
        for kw in extra:
            if kw not in keywords:
                keywords.append(kw)
        log_trace(
            task_id, SYSTEM_MATERIAL,
            f"已确定检索词（{_preview_keywords(keywords)}），正在检索医学文献库...",
        )
        batch_id, doc_count = await get_docs(keywords, task_id)
        log_trace(
            task_id, SYSTEM_MATERIAL,
            f"文献素材准备完成，共入库 {doc_count} 条素材" if doc_count > 0 else "医学文献库未检索到匹配素材",
        )
        await stop_cule(task_id if task_id is not None else cule_id)
        logger.info(f'{task_id} end')
        success = True
    except Exception as e:
        # 任务失败
        logger.info(f'{task_id} failed: {e}')
        success = False
        raise  # 重新抛出异常以便上层捕获
    finally:
        end_datetime = datetime.now(TZ_CST)
        # 记录任务结束（成功或失败）
        await redis.task_stats.record_end(task_id, success)
        # 保存任务记录到 MongoDB
        await task_records.save_task_record(
            task_id=task_id,
            start_datetime=start_datetime,
            end_datetime=end_datetime,
            status="success" if success else "failed"
        )
        # 释放任务锁
        await redis.task_lock.release(task_id)
        logger.info(f'{task_id} 任务锁已释放，统计已更新')

    return {
        'task_id': task_id,
        'batch_id': batch_id,
        'keywords': keywords,
        'doc_count': doc_count,
        'status': 'success',
        'duration': (end_datetime - start_datetime).total_seconds(),
    }


def generate_material(task_id: str, task_keyword: str = '') -> dict:
    """
    generate_material_async 的同步包装，供非异步调用方使用。

    Returns:
        dict: 同 generate_material_async
    """
    return asyncio.run(generate_material_async(task_id, task_keyword))

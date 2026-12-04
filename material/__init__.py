import asyncio

from .generate import TaskInProgressError
from .generate import generate_material
from .generate import generate_material_async
from .services.docs_stats import get_docs_stats
from .services.stats import get_stats
from .utils import logger

__all__ = [
    'generate_material',
    'generate_material_async',
    'get_docs_stats',
    'get_stats',
    'start_mining_loop',
    'start_mining_loop_async',
]

# 主动挖掘的轮次间隔（秒）
MINING_INTERVAL = 600


async def start_mining_loop_async():
    """
    主动挖掘循环（协程版）：每 MINING_INTERVAL 秒执行一轮素材生成。

    以 task_id=None 调用 generate_material_async，走其内部的主动分支
    （自主检索未处理线索），与被动触发共用后续的关键词推演与入库流程。

    本函数永不返回。单轮异常不会中断循环，仅记录日志后等待下一轮，
    避免一次数据库抖动或接口故障导致常驻任务永久退出。

    供已有事件循环的场景使用（如 FastAPI 的 lifespan 中
    asyncio.create_task(start_mining_loop_async())）。
    多线程启动请用 start_mining_loop。
    """
    logger.info(f'主动挖掘循环已启动，间隔 {MINING_INTERVAL} 秒')
    while True:
        # 先等待再执行：避免服务启动瞬间与其他初始化任务争抢资源
        await asyncio.sleep(MINING_INTERVAL)
        try:
            result = await generate_material_async(None)
            if result['status'] == 'skipped':
                logger.info('本轮无待处理线索，等待下一轮')
            else:
                logger.info(
                    f'主动挖掘完成: batch_id={result["batch_id"]}, '
                    f'doc_count={result["doc_count"]}, duration={result["duration"]:.2f}s'
                )
        except TaskInProgressError:
            # 上一轮尚未结束（任务锁未释放），本轮跳过即可，不属异常
            logger.info('上一轮主动挖掘仍在进行，跳过本轮')
        except Exception as error:
            logger.error(error)
            logger.error('主动挖掘本轮失败，等待下一轮')


def start_mining_loop():
    """
    主动挖掘循环（线程入口）：在当前线程内新建独立事件循环并常驻运行。

    用于以多线程方式启动，例如：

        threading.Thread(target=material.start_mining_loop, daemon=True).start()

    注意事件循环的归属：generate_material_async 依赖的 motor 与 aiohttp
    会将连接绑定到创建它们的事件循环，故此处由 asyncio.run 建立单一循环并
    全程复用；不可在本线程内改用同步版 generate_material，其每次调用都会
    新建并关闭事件循环，第二轮将因连接绑定在已关闭的循环上而失败。

    本函数永不返回。
    """
    asyncio.run(start_mining_loop_async())

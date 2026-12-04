"""Full six-platform ECAC V2 orchestration over the frozen stage modules."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .article_cover import generate_article_cover
from .planner import ARTICLE_PLATFORMS, plan_article
from .release import assemble_release
from .source import PreparedSource, prepare_source
from .transport import JsonTransport
from .writer import WriterResult, write_article
from .xhs import paginate_xhs_article, write_xhs_article
from .xhs_image import generate_xhs_images
from .xhs_publish import XhsPublishCopyResult, generate_xhs_publish_copy

# Stage 5C：六平台顶层并发——五个文章分支 + 一个 XHS 分支，恰好一层线程池。
# 不打开第二层并发（XHS 页级并发生成暂缓）。
_BRANCH_CONCURRENCY = 6


def _run_article_branch(
    *,
    prepared_source: PreparedSource,
    platform: str,
    article_transport: JsonTransport,
    work_dir: Path,
) -> tuple[str, WriterResult, Path]:
    """单个文章平台分支：Planner → Writer → Cover 严格串行。

    Stage 5C 并发合同：分支线程内只做本平台计算与本平台目录下的文件
    写入，不触碰共享结果容器——结果只通过返回值交给主线程统一收集。
    """

    planner_result = plan_article(prepared_source, platform, article_transport)
    writer_result = write_article(
        prepared_source,
        platform,
        planner_result,
        article_transport,
    )
    cover_path = work_dir / platform / "cover.png"
    generate_article_cover(
        theme=writer_result.cover.headline,
        core_message=planner_result.core_value.statement,
        platform=platform,
        output_path=cover_path,
    )
    return platform, writer_result, cover_path


def _run_xhs_branch(
    *,
    prepared_source: PreparedSource,
    xhs_transport: JsonTransport,
    work_dir: Path,
) -> tuple[list[Path], XhsPublishCopyResult]:
    """XHS 分支：Writer → Paginator → Qwen Pages → Publish Copy 严格串行。

    分支内部节点顺序与串行版完全一致；Qwen 页图生成受
    qwen_rate_limit 的进程级闸门约束（在 xhs_image 内部接线）。
    """

    xhs_article = write_xhs_article(prepared_source, xhs_transport)
    xhs_pagination = paginate_xhs_article(xhs_article, xhs_transport)
    xhs_page_paths = generate_xhs_images(xhs_pagination, work_dir / "xhs_pages")
    xhs_publish_copy = generate_xhs_publish_copy(xhs_article, xhs_transport)
    return xhs_page_paths, xhs_publish_copy


def run_full_pipeline(
    *,
    markdown_path: Path,
    title: str,
    article_transport: JsonTransport,
    xhs_transport: JsonTransport,
    work_dir: Path,
    release_base: Path,
) -> Path:
    """Run every frozen stage once and assemble the six-platform release.

    Stage 5C：六个平台分支在 ThreadPoolExecutor 中并发执行。
    业务节点数量、输入输出与串行版完全一致，只改变执行策略。
    """

    prepared_source = prepare_source(title=title, markdown_path=markdown_path)

    article_results: dict[str, WriterResult] = {}
    cover_paths: dict[str, Path] = {}
    xhs_page_paths: list[Path] = []
    xhs_publish_copy: XhsPublishCopyResult | None = None
    first_failure: Exception | None = None

    # 六个任务恰好对应六个 worker：全部立即启动，无排队、无二层并发。
    with ThreadPoolExecutor(max_workers=_BRANCH_CONCURRENCY) as executor:
        article_futures = {
            platform: executor.submit(
                _run_article_branch,
                prepared_source=prepared_source,
                platform=platform,
                article_transport=article_transport,
                work_dir=work_dir,
            )
            for platform in sorted(ARTICLE_PLATFORMS)
        }
        xhs_future = executor.submit(
            _run_xhs_branch,
            prepared_source=prepared_source,
            xhs_transport=xhs_transport,
            work_dir=work_dir,
        )

        # Stage 5C 失败合同：任一分支失败 → 整个 run 失败、不组装 release，
        # 但其他已启动的分支允许自然结束（不杀线程、不做取消框架）。
        # 因此必须收集"全部" future 的结果之后才抛出第一个异常——
        # 既保证异常向上传播，也保证本函数返回/抛出时没有任何后台线程
        # 仍在写 work_dir（with 块退出即 shutdown(wait=True)，六线程必已汇合）。
        for platform in sorted(ARTICLE_PLATFORMS):
            try:
                _, writer_result, cover_path = article_futures[platform].result()
                # 主线程按固定平台顺序写入结果容器：
                # 写入顺序与线程完成顺序解耦，release 输出保持确定性。
                article_results[platform] = writer_result
                cover_paths[platform] = cover_path
            except Exception as exc:  # noqa: BLE001 - 分支失败统一收集后再抛
                if first_failure is None:
                    first_failure = exc
        try:
            xhs_page_paths, xhs_publish_copy = xhs_future.result()
        except Exception as exc:  # noqa: BLE001 - 分支失败统一收集后再抛
            if first_failure is None:
                first_failure = exc

    if first_failure is not None:
        raise first_failure
    if xhs_publish_copy is None:
        # 逻辑上不可达：XHS 分支失败时上方必已抛出。
        raise RuntimeError("unreachable: xhs branch result missing")

    # assemble_release 只在主线程执行一次，且仅在全部分支成功后发生。
    return assemble_release(
        prepared_source=prepared_source,
        article_results=article_results,
        cover_paths=cover_paths,
        xhs_page_paths=xhs_page_paths,
        xhs_publish_copy=xhs_publish_copy,
        release_base=release_base,
    )

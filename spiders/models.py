# -*- coding: utf-8 -*-
"""
爬虫数据模型
"""
import time
from typing import Optional, List
from pydantic import BaseModel, Field


class Article(BaseModel):
    """
    爬取的文章数据模型（统一格式）
    """
    # ========== 基础字段 ==========
    source: str                          # 来源：weibo | baidu | bocha
    source_id: str                       # 来源平台ID
    source_type: str                     # 类型：social | media | search
    channel_name: str = ''               # 频道名称

    article_id: str = ''                 # 文章原始ID
    article_type: str = 'article'        # 类型：article | hot_topic_post

    # ========== 内容字段 ==========
    title: str = ''
    url: str = ''
    description: str = ''
    content: str = ''
    author: str = ''
    cover_img: str = ''

    # ========== 时间字段 ==========
    published_time: int = 0              # 发布时间（13位时间戳）
    published_time_str: str = ''
    collected_time: int = Field(default_factory=lambda: int(time.time() * 1000))
    collected_time_str: str = ''

    # ========== 状态字段 ==========
    status: str = 'raw'                  # raw | processed | clustered

    # ========== 热搜关联字段 ==========
    topic_id: str = ''                   # 热搜话题ID
    topic_title: str = ''                # 热搜标题
    topic_url: str = ''                  # 热搜URL

    # ========== 搜索关联字段 ==========
    task_id: str = ''                    # 搜索任务ID
    keyword: str = ''                    # 搜索关键词

    def to_dict(self, exclude_empty: bool = False) -> dict:
        """
        转换为字典

        Args:
            exclude_empty: 是否排除空值字段
        """
        result = {}
        for key, value in self.__dict__.items():
            # 跳过空值
            if exclude_empty:
                if value == '' or value == 0 or value == [] or value == {}:
                    continue

            if hasattr(value, 'to_dict'):
                result[key] = value.to_dict()
            elif isinstance(value, list):
                result[key] = [
                    item.to_dict() if hasattr(item, 'to_dict') else item
                    for item in value
                ]
            else:
                result[key] = value
        return result


class Channel(BaseModel):
    """
    采集频道配置（对应 craw_channels 表）
    """
    channel_id: str                      # 频道ID（业务主键）
    channel_name: str                    # 频道名称
    channel_url: str = ''                # 频道URL
    source_id: str                       # 来源平台ID
    source: str                          # 来源平台名称

    spider_template: str                 # 采集模板（类名）
    interval_seconds: int                # 采集间隔（秒）
    extra_params: dict = Field(default_factory=dict)

    last_crawl_time: int = 0             # 上次采集时间
    next_crawl_time: int = 0             # 下次采集时间
    latest_published_time: int = 0       # 最新文章发布时间

    enable_pagination: int = 1           # 是否启用翻页
    error_times: int = 0                 # 错误次数
    is_active: int = 1                   # 是否启用

    crawl_status: str = 'initial'        # 采集状态
    # initial | running | completed | failed


class SearchTask(BaseModel):
    """
    搜索任务配置（对应 craw_search_task 表）
    """
    task_id: str                         # 任务ID
    task_type: str = 'oneshot'           # 任务类型 oneshot一次性 | recurring周期性
    keyword: str                         # 搜索关键词
    platform: str                        # 平台：bocha | weibo | baidu
    search_params: dict = Field(default_factory=dict)

    # 状态：pending | crawling | crawled | mining | completed | failed
    status: str = 'pending'

    # 时间字段（按阶段拆分，可选）
    created_time: int = Field(default_factory=lambda: int(time.time() * 1000))
    crawl_start_time: Optional[int] = None
    crawl_end_time: Optional[int] = None
    mining_start_time: Optional[int] = None
    mining_end_time: Optional[int] = None
    failed_time: Optional[int] = None

    # 耗时字段（可选）
    crawl_duration_ms: Optional[int] = None
    mining_duration_ms: Optional[int] = None

    # 结果字段（可选）
    article_count: Optional[int] = None   # 采集到的文章数量
    article_ids: Optional[List[str]] = None  # 所有文章ID
    error_message: Optional[str] = None
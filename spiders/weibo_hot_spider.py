# -*- coding: utf-8 -*-
"""
微博热搜爬虫
采集微博热搜榜单及热门微博
"""
import re
import logging
import time
import requests
from lxml import etree
from typing import List
from spiders.time_utils import parse_time, format_time, TimeParseError

from spiders.scheduled_spider import ScheduledSpider
from spiders.models import Article
from loggers import logger


class WeiboHotSpider(ScheduledSpider):
    """
    微博热搜爬虫
    采集微博热搜榜单，并进入每个热搜话题爬取热门微博
    """

    def __init__(self, channel_config: dict):
        """
        Args:
            channel_config: 频道配置
        """
        super().__init__(channel_config)

        # 从频道配置中获取资源（headers、cookies等）
        resource = channel_config.get("resource", {})
        self.headers = resource.get("headers", {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })
        self.cookies = resource.get("cookies", {})

    @property
    def source(self) -> str:
        """数据来源"""
        return "微博"

    @property
    def source_id(self) -> str:
        """来源ID"""
        return self.channel.source_id

    def fetch(self) -> List[Article]:
        """
        采集微博热搜榜单及热门微博

        Returns:
            List[Article]: 文章列表
        """
        channel_name = self.channel.channel_name
        channel_url = self.channel.channel_url

        logger.info(f"[微博/{channel_name}] 开始采集")

        # 获取热搜榜单
        resp = requests.get(url=channel_url, headers=self.headers, cookies=self.cookies, timeout=15)
        resp.raise_for_status()
        data = resp.json()

        articles = []

        # 根据频道类型选择数据源
        if channel_name == "热搜榜":
            topic_items = data.get("data", {}).get("realtime", [])
        else:
            topic_items = data.get("data", {}).get("band_list", [])

        if not topic_items:
            logger.warning(f"[微博/{channel_name}] 热搜列表为空")
            return articles

        logger.info(f"[微博/{channel_name}] 获取到 {len(topic_items)} 条热搜")

        # 遍历每个热搜话题
        for topic_item in topic_items:
            topic_name = topic_item.get("note") or topic_item.get('word') or ''
            if not topic_name:
                continue

            try:
                # 构造话题搜索URL
                topic_url = "https://s.weibo.com/weibo"
                params = {"q": f"#{topic_name}#"}

                # 访问话题页面
                resp_topic = requests.get(
                    url=topic_url,
                    headers=self.headers,
                    params=params,
                    cookies=self.cookies,
                    timeout=15
                )
                resp_topic.raise_for_status()
                topic_url = resp_topic.url

                # 解析话题页面，获取热门微博
                html = etree.HTML(resp_topic.text)
                items = html.xpath('//div[@class="card-wrap"]')

                if not items:
                    error_msg = f"[微博/{channel_name}]-[{topic_name}]-[没有微博]-[cookie可能失效]"
                    logger.error(error_msg)
                    raise Exception(error_msg)

                cnt = 0
                for item in items:
                    # 只采集热门、置顶微博
                    if not item.xpath('./div[@class="card-top"]'):
                        continue

                    # 提取微博内容
                    content = ''
                    if content_tab := item.xpath('.//div[@class="card-feed"]//div[@class="content"]/p[last()]'):
                        content = content_tab[0].xpath('string(.)').strip()

                    if not content:
                        continue

                    # 提取微博URL和ID
                    detail_url_a = item.xpath('.//div[@class="card-feed"]//div[@class="content"]//div[@class="from"]/a[1]/@href')[0]
                    aid = detail_url_a.split('/')[-1].split('?')[0]
                    detail_url_a = re.sub(r'\?.*', '', detail_url_a)
                    detail_url = f'https:{detail_url_a}'

                    # 提取发布时间
                    published_time_text = item.xpath('.//div[@class="card-feed"]//div[@class="content"]//div[@class="from"]/a[1]/text()')[0].strip()
                    published_time_text = re.sub(r'转赞人数.*', '', published_time_text).strip()

                    # 解析时间
                    published_time_a = item.xpath('.//div[@class="card-feed"]//div[@class="content"]//div[@class="from"]/a[1]/text()')[0].strip()
                    published_time_a = re.sub('转赞人数.*', '', published_time_a)
                    try:
                        published_time = parse_time(published_time_a.strip(), raise_on_error=True)
                    except TimeParseError:
                        logger.error(
                            f"[{self.source}/{channel_name}]-[{topic_name}]-[时间解析失败跳过]-[{published_time_a.strip()!r}]")
                        continue
                    published_time_str = format_time(published_time)

                    # 创建文章对象
                    article = Article(
                        source="微博",
                        source_type="social",
                        source_id="4",
                        channel_name=channel_name,
                        article_id=aid,
                        article_type='hot_topic_post',
                        title=content,
                        content=content,
                        url=detail_url,
                        published_time=published_time,
                        published_time_str=published_time_str,
                        collected_time=int(time.time() * 1000),
                        collected_time_str=format_time(int(time.time() * 1000)),
                        topic_title=topic_name,
                        topic_url=topic_url
                    )

                    articles.append(article)
                    cnt += 1

                time.sleep(1)  # 避免请求过快

            except Exception as e:
                logger.error(f"[微博/{channel_name}]-[{topic_name}]-[采集失败]: {e}")
                continue

        logger.info(f"[微博/{channel_name}] 完成：{len(topic_items)} 条热搜 {len(articles)} 条微博")
        return articles


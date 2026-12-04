# -*- coding: utf-8 -*-
"""
百度热搜爬虫 - 混合模式
列表页用 DrissionPage（绕过验证），详情页用 requests（速度快）
话题页优先用 requests，失败时降级到 DrissionPage
"""
import re
import sys
import json
import logging
import time
import requests
import trafilatura
from lxml import etree
from typing import List
from DrissionPage import ChromiumPage, ChromiumOptions
from spiders.time_utils import parse_time, format_time, TimeParseError

from spiders.scheduled_spider import ScheduledSpider
from spiders.models import Article

logger = logging.getLogger(__name__)

# requests 请求的 headers
REQUEST_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    'Accept-Encoding': 'gzip, deflate, br',
    'Connection': 'keep-alive',
    'Upgrade-Insecure-Requests': '1',
}


class BaiduHotSpider(ScheduledSpider):
    """
    百度热搜爬虫
    策略：列表页用 DrissionPage，话题页优先 requests，文章详情页用 requests + trafilatura
    """

    def __init__(self, channel_config: dict):
        """
        Args:
            channel_config: 频道配置
        """
        super().__init__(channel_config)
        self.page = None

    @property
    def source(self) -> str:
        """数据来源"""
        return "百度"

    @property
    def source_id(self) -> str:
        """来源ID"""
        return "5"

    def _init_browser(self, force_restart=False):
        """初始化浏览器 - 只用于访问百度列表页"""
        if self.page and not force_restart:
            return

        if self.page and force_restart:
            self._close_browser()

        logger.info("初始化 DrissionPage 浏览器（用于列表页）...")

        co = ChromiumOptions()
        co.set_argument("--headless=new")  # 无头模式

        # 关键：多频道并发时各自独立的浏览器（自动分配端口 + 独立用户数据目录）
        co.auto_port()

        # Linux服务器稳定性优化
        if sys.platform.startswith("linux"):
            co.set_argument("--disable-dev-shm-usage")
            co.set_argument("--disable-setuid-sandbox")
            co.set_argument("--single-process")

        # 关键：设置 User-Agent
        co.set_user_agent('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36')

        # 其他优化参数
        co.set_argument('--disable-blink-features=AutomationControlled')
        co.set_argument('--no-sandbox')
        co.set_argument('--disable-gpu')
        co.set_argument('--window-size=1920,1080')

        # 不加载图片（加速）
        co.set_argument('--blink-settings=imagesEnabled=false')

        # 性能优化：禁用不必要的功能
        co.set_argument('--disable-extensions')
        co.set_argument('--disable-software-rasterizer')
        co.set_argument('--disable-background-networking')
        co.set_argument('--disable-background-timer-throttling')
        co.set_argument('--disable-renderer-backgrounding')

        # 资源限制优化（降低内存占用）
        co.set_argument('--max-old-space-size=512')
        co.set_argument('--disk-cache-size=1')

        self.page = ChromiumPage(co)
        self.page.set.timeouts(base=20, page_load=30)
        self.page.set.load_mode.eager()

        logger.info("浏览器初始化完成")

    def _fetch_topic_page_with_requests(self, topic_url: str, topic_name: str):
        """
        使用 requests 获取话题页内容（优先方案）
        返回: (html对象, 是否成功)
        """
        try:
            logger.info(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[尝试用 requests 获取]")
            resp = requests.get(topic_url, headers=REQUEST_HEADERS, timeout=10)
            resp.raise_for_status()

            # 检查是否被安全验证拦截
            if '百度安全验证' in resp.text or '请输入验证码' in resp.text:
                logger.warning(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[requests 被拦截]")
                return None, False

            html = etree.HTML(resp.text)
            items = html.xpath('//div[@class="result c-container xpath-log new-pmd"]')

            if items:
                logger.info(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[requests 成功，获取到 {len(items)} 个结果]")
                return html, True
            else:
                logger.warning(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[requests 未找到结果]")
                return None, False

        except Exception as e:
            logger.warning(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[requests 失败: {str(e)}]")
            return None, False

    def _fetch_topic_page_with_drissionpage(self, topic_url: str, topic_name: str):
        """
        使用 DrissionPage 获取话题页内容（降级方案）
        返回: (html对象, 是否成功)
        """
        try:
            logger.info(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[降级使用 DrissionPage]")
            self.page.get(topic_url, retry=2, interval=1)
            time.sleep(1.5)

            # 检查是否被安全验证拦截
            if '百度安全验证' in self.page.html:
                logger.warning(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[DrissionPage 也被拦截]")
                return None, False

            html = etree.HTML(self.page.html)
            items = html.xpath('//div[@class="result c-container xpath-log new-pmd"]')

            if items:
                logger.info(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[DrissionPage 成功，获取到 {len(items)} 个结果]")
                return html, True
            else:
                logger.warning(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[DrissionPage 未找到结果]")
                return None, False

        except Exception as e:
            logger.error(f"[{self.source}/{self.channel.channel_name}]-[话题]-[{topic_name}]-[DrissionPage 失败: {str(e)}]")
            return None, False

    def _close_browser(self):
        """关闭浏览器"""
        try:
            if self.page:
                self.page.quit()
                self.page = None
                logger.info("浏览器已关闭")
        except Exception as e:
            logger.error(f"关闭浏览器时出错: {str(e)}")

    def fetch(self) -> List[Article]:
        """
        采集百度热搜榜单及文章
        策略：百度列表页用 DrissionPage，文章详情页用 requests
        """
        try:
            channel_name = self.channel.channel_name
            logger.info(f"[开始采集]-[{self.source}/{channel_name}]")

            # 初始化浏览器（用于访问百度）
            self._init_browser()

            # 使用 DrissionPage 访问百度搜索页
            url = "https://www.baidu.com/s?wd=%E4%BB%8A%E6%99%9A%E6%B2%B9%E4%BB%B7%E5%B0%86%E8%B0%83%E6%95%B4&tn=baidutop10&rsv_idx=2&usm=1&ie=utf-8&rsv_pq=f43276630106f485&oq=%E4%BB%8A%E6%99%9A%E6%B2%B9%E4%BB%B7%E5%B0%86%E8%B0%83%E6%95%B4&rsv_t=ebe4cxpc%2BNZ4XFvwTeUTNe%2FD7wPuOjl5qxdOxRAJBzQR2lXz4F0xoWhWqKq0TZ3lV8mZ&rqlang=cn&rsv_dl=0_right_msb_pchot_20811&sa=0_right_msb_pchot_20811"
            logger.info(f"[{self.source}/{channel_name}]-[访问百度搜索页]-[{url}]")

            self.page.get(url, retry=2, interval=2)
            time.sleep(1)

            # 如果是民生榜，点击切换
            if channel_name == '民生榜':
                self.page.ele('text:民生榜').click()
                time.sleep(1)

            html_content = self.page.html
            html = etree.HTML(html_content)
            topic_items = html.xpath('//div[contains(@class, "opr-toplist1-table")]//div[contains(@class, "toplist1-tr_")]')

            if not topic_items:
                logger.error(f"[{self.source}/{channel_name}]-[打开失败]-[未获取到热搜数据]")
                raise Exception("未获取到热搜数据")

            articles = []
            base_url = "https://www.baidu.com"

            for topic_item in topic_items:
                topic_name = topic_item.xpath('.//a/@title')[0].strip()
                href = topic_item.xpath('.//a/@href')[0]
                topic_url = base_url + href

                # 优先使用 requests 获取话题页（速度快，不易触发验证）
                html, success = self._fetch_topic_page_with_requests(topic_url, topic_name)

                # requests 失败，降级使用 DrissionPage
                if not success:
                    html, success = self._fetch_topic_page_with_drissionpage(topic_url, topic_name)

                # 两种方式都失败，跳过这个话题
                if not success or html is None:
                    logger.warning(f"[{self.source}/{channel_name}]-[话题]-[{topic_name}]-[两种方式都失败，跳过]")
                    continue

                # 解析文章列表
                items = html.xpath('//div[@class="result c-container xpath-log new-pmd"]')

                if not items:
                    logger.warning(f"[{self.source}/{channel_name}]-[话题]-[{topic_name}]-[没有找到文章]")
                    continue

                cnt = 0
                for item in items:
                    try:
                        # 提取标题
                        title_tab = item.xpath('.//h3')
                        if not title_tab:
                            continue
                        title = title_tab[0].xpath('string(.)').strip()

                        # 提取时间
                        published_time_tabs = item.xpath('.//div[@data-module="abstract"]//span[contains(@class, "prefix-time")]/text()')
                        if not published_time_tabs:
                            continue

                        published_time = parse_time(published_time_tabs[0].strip(), raise_on_error=True)
                        published_time_str = format_time(published_time)

                        # 提取描述
                        description_tab = item.xpath('.//div[@data-module="abstract"]//span[contains(@class, "summary-text")]')
                        description = description_tab[0].xpath('string(.)').strip() if description_tab else ""

                        # 提取URL
                        detail_urls = item.xpath('./@mu')
                        if not detail_urls:
                            continue
                        detail_url = detail_urls[0]

                        # 创建文章对象
                        article = Article(
                            source="百度",
                            source_type="social",
                            source_id="5",
                            channel_name=channel_name,
                            article_type='hot_topic_post',
                            title=title,
                            description=description,
                            url=detail_url,
                            published_time=published_time,
                            published_time_str=published_time_str,
                            collected_time=int(time.time() * 1000),
                            collected_time_str=format_time(int(time.time() * 1000)),
                            topic_title=topic_name,
                            topic_url=topic_url
                        )

                        # 获取文章详细内容（使用 requests + trafilatura，快速）
                        if not description:
                            detail_data = self._get_detail(article.url, channel_name)
                            if detail_data:
                                if detail_data['content']:
                                    article.content = detail_data['content']
                                # 如果标题不完整，使用提取的完整标题
                                if detail_data.get('title') and len(detail_data.get('title', '')) > len(title):
                                    article.title = detail_data.get('title')

                        articles.append(article)
                        cnt += 1

                    except Exception as e:
                        logger.error(f"[{self.source}/{channel_name}]-[处理文章时出错]-[{str(e)}]")
                        continue

                logger.info(f"[{self.source}/{channel_name}]-[{topic_name}]-[{cnt}篇文章]")

                # requests 成功的话题，可以缩短等待时间
                if success:
                    time.sleep(1)
                else:
                    time.sleep(2)

            logger.info(f"[{self.source}/{channel_name}]-[完成采集]-[{len(topic_items)}个话题]-[{len(articles)}篇文章]")
            return articles

        except Exception as e:
            logger.error(f"[{self.source}/{self.channel.channel_name}]-[采集过程出错]-[{str(e)}]", exc_info=True)
            raise

        finally:
            # 确保关闭浏览器
            self._close_browser()

    def _get_detail(self, detail_url: str, channel_name: str):
        """
        获取文章详细内容
        使用 requests + trafilatura（不用浏览器，速度快）
        """
        try:
            # 使用 trafilatura 的 fetch_url（内部用 requests）
            downloaded = trafilatura.fetch_url(detail_url)
            if not downloaded:
                logger.error(f"[{self.source}/{channel_name}]-[无法下载页面]-[{detail_url}]")
                return None

            result = trafilatura.extract(
                downloaded,
                include_comments=False,
                include_tables=True,
                output_format='json',
                url=detail_url
            )

            if not result:
                logger.error(f"[{self.source}/{channel_name}]-[详情页无法提取内容]-[{detail_url}]")
                return None

            data = json.loads(result)

            content = data.get('text', '')
            if content:
                if '网络不给力，请稍后重试' in content or '当前环境异常' in content or '完成验证后' in content:
                    content = ''

            return {
                'content': content,
                'title': data.get('title', ''),
                'author': data.get('author', ''),
                'date': data.get('date', ''),
                'description': data.get('description', ''),
                'sitename': data.get('sitename', ''),
            }

        except Exception as e:
            logger.error(f"[{self.source}/{channel_name}]-[提取内容失败]-[{detail_url}]-[{str(e)}]")
            return None

"""
提供可配置的外部知识库接口。
"""
import asyncio

import aiohttp
from requests import post

from config import KNOWLEDGE_API_KEY, KNOWLEDGE_BASE_URL
from ..utils import logger


class Knowledge:
    BASE_URL = KNOWLEDGE_BASE_URL

    def __init__(self, api_key: str = None):
        if not self.BASE_URL:
            raise ValueError("KNOWLEDGE_BASE_URL 未配置")
        secret_key = api_key if api_key else KNOWLEDGE_API_KEY
        self.headers = {
            'Content-Type': 'application/json',
            'Authorization': f'Bearer {secret_key}'
        }

    @staticmethod
    def _buildLiteratureGuideParams(keywords: list, doc_type: str, count: int, **kwargs) -> dict:
        """构建文献/指南检索的请求参数"""
        return {
            'query': ' '.join(keywords),
            'type': doc_type,
            'count': count,
            **kwargs,
        }

    @staticmethod
    def _buildInstructionParams(keywords: list, count: int, **kwargs) -> dict:
        """构建说明书检索的请求参数"""
        return {
            'query': ' '.join(keywords),
            'count': count,
            **kwargs,
        }

    @staticmethod
    def _buildClinicalTrialParams(keywords: list, count: int, **kwargs) -> dict:
        """构建临床试验检索的请求参数"""
        return {
            'query': ' '.join(keywords),
            'count': count,
            **kwargs,
        }

    def literature(self, keywords: list, count: int = 10, **kwargs) -> list:
        url = f'{self.BASE_URL}/literature-guide'
        data = self._buildLiteratureGuideParams(keywords, 'literature', count, **kwargs)
        response_data = None
        try:
            response = post(url=url, headers=self.headers, json=data)
            response_data = response.json()
            return response_data['data']['literature']['list']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return []

    def guide(self, keywords: list, count: int = 10, **kwargs) -> list:
        url = f'{self.BASE_URL}/literature-guide'
        data = self._buildLiteratureGuideParams(keywords, 'guide', count, **kwargs)
        response_data = None
        try:
            response = post(url=url, headers=self.headers, json=data)
            response_data = response.json()
            return response_data['data']['guide']['list']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return []

    def instruction(self, keywords: list, count: int = 10, **kwargs) -> dict:
        url = f'{self.BASE_URL}/instruction'
        data = self._buildInstructionParams(keywords, count, **kwargs)
        response_data = None
        try:
            response = post(url=url, headers=self.headers, json=data)
            response_data = response.json()
            return response_data['data']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return {}

    def clinicalTrial(self, keywords: list, count: int = 10, **kwargs) -> list:
        url = f'{self.BASE_URL}/clinical-trial'
        data = self._buildClinicalTrialParams(keywords, count, **kwargs)
        response_data = None
        try:
            response = post(url=url, headers=self.headers, json=data)
            response_data = response.json()
            return response_data['data']['list']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return []

    async def literatureAsync(self, keywords: list, count: int = 10, session: aiohttp.ClientSession = None, **kwargs) -> list:
        url = f'{self.BASE_URL}/literature-guide'
        data = self._buildLiteratureGuideParams(keywords, 'literature', count, **kwargs)
        response_data = None
        try:
            if session is not None:
                async with session.post(url=url, headers=self.headers, json=data) as response:
                    response_data = await response.json()
                    return response_data['data']['literature']['list']
            async with aiohttp.ClientSession() as own_session:
                async with own_session.post(url=url, headers=self.headers, json=data) as response:
                    response_data = await response.json()
                    return response_data['data']['literature']['list']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return []

    async def literatureMultiAsync(self, keywords: list, count: int = 10, **kwargs) -> list:
        """
        逐个关键词分别检索文献并合并去重。

        接口的 query 按全词匹配处理：多个关键词拼成一个 query 时，只要其中
        混入命中为 0 的生僻词（如具体菌株号、化合物名），整组结果就会被拖成
        空。故此处对每个关键词单独检索，再按文献 id 去重合并，避免相互干扰。

        Args:
            keywords: 关键词列表，逐个独立检索
            count: 单个关键词返回的文献条数上限

        Returns:
            list: 合并去重后的文献列表；无关键词或全部无命中时返回空列表
        """
        keywords = [kw.strip() for kw in keywords if kw and kw.strip()]
        if not keywords:
            return []

        async with aiohttp.ClientSession() as shared_session:
            results = await asyncio.gather(
                *(self.literatureAsync([kw], count, session=shared_session, **kwargs) for kw in keywords)
            )

        merged = []
        seen = set()
        for docs in results:
            for doc in docs:
                # 优先按文献 id 去重；无 id 时退化为整条内容去重
                doc_id = doc.get('id')
                key = doc_id if doc_id else id(doc)
                if key in seen:
                    continue
                seen.add(key)
                merged.append(doc)
        return merged

    async def guideAsync(self, keywords: list, count: int = 10, **kwargs) -> list:
        url = f'{self.BASE_URL}/literature-guide'
        data = self._buildLiteratureGuideParams(keywords, 'guide', count, **kwargs)
        response_data = None
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url=url, headers=self.headers, json=data) as response:
                    response_data = await response.json()
                    return response_data['data']['guide']['list']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return []

    async def instructionAsync(self, keywords: list, count: int = 10, **kwargs) -> dict:
        url = f'{self.BASE_URL}/instruction'
        data = self._buildInstructionParams(keywords, count, **kwargs)
        response_data = None
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url=url, headers=self.headers, json=data) as response:
                    response_data = await response.json()
                    return response_data['data']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return {}

    async def clinicalTrialAsync(self, keywords: list, count: int = 10, **kwargs) -> list:
        url = f'{self.BASE_URL}/clinical-trial'
        data = self._buildClinicalTrialParams(keywords, count, **kwargs)
        response_data = None
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url=url, headers=self.headers, json=data) as response:
                    response_data = await response.json()
                    return response_data['data']['list']
        except Exception as error:
            logger.error(f'{error=}')
            logger.error(f'{keywords=}')
            logger.error(f'{response_data=}')
            return []

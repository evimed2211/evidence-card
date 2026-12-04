# -*- coding: utf-8 -*-
import json
from typing import Optional

from fastapi import Header, HTTPException

from config import AUTH_ALLOW_REDIS_TOKEN
from geo_plugin.api_keys import user_from_authorization


async def get_current_user_id(
        token: Optional[str] = Header(None, description="可选外部 Token（需开启 AUTH_ALLOW_REDIS_TOKEN）"),
        authorization: Optional[str] = Header(None, description="Bearer <本地 API Key>"),
) -> str:
    if not AUTH_ALLOW_REDIS_TOKEN or not token:
        key_user = user_from_authorization(authorization)
        if key_user:
            return str(key_user["user_id"])
        detail = "请求头缺失 token" if AUTH_ALLOW_REDIS_TOKEN else "API Key 无效或缺失"
        raise HTTPException(status_code=401, detail=detail)

    from loggers import logger
    from services.redis import client as redis_client

    token = token.strip()
    redis_key = f"access_token_{token}"

    try:
        conn_kwargs = redis_client.connection_pool.connection_kwargs
        redis_value = await redis_client.get(redis_key)

        if not redis_value:
            logger.warning(f"[Auth] 在 DB={conn_kwargs.get('db')} 中未找到 {repr(redis_key)}")
            raise HTTPException(status_code=401, detail="Token 无效或已过期")

        redis_map = json.loads(redis_value)
        user_id = redis_map.get("userId")

        if not user_id:
            raise HTTPException(status_code=401, detail="Token 数据异常，未找到 userId")

        return str(user_id)

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[Auth] Redis 查询异常: {e}")
        raise HTTPException(status_code=500, detail=f"权限验证系统内部错误: {str(e)}")


async def user_id_from_token(token: Optional[str]) -> Optional[str]:
    """外部 Redis token → userId；未开启开关、无效、过期或异常均返回 None。"""
    if not AUTH_ALLOW_REDIS_TOKEN or not token or not token.strip():
        return None
    from loggers import logger
    from services.redis import client as redis_client

    try:
        redis_value = await redis_client.get(f"access_token_{token.strip()}")
        if not redis_value:
            return None
        user_id = json.loads(redis_value).get("userId")
        return str(user_id) if user_id else None
    except Exception as e:  # noqa: BLE001
        logger.error(f"[Auth] Redis 查询异常: {e}")
        return None

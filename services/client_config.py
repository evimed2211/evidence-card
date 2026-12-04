# -*- coding: utf-8 -*-
from config import CLIENT_REGISTRY, DEFAULT_CLIENT_CONFIG as DEFAULT_CONFIG


def get_client_config(task_id: str) -> dict:
    cfg = dict(DEFAULT_CONFIG)
    cfg.update(CLIENT_REGISTRY.get(task_id, {}))
    return cfg


def resolve_card_mode(task_id: str) -> str:
    return get_client_config(task_id)["mode"]

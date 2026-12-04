# -*- coding: utf-8 -*-
"""
dao.py —— 统一数据访问层 (DAO)

职责：封装所有对 MySQL 的底层 SQL 操作，隔离业务逻辑。
"""
import pymysql
from services.database import get_db_connection
from config import DEFAULT_AUTHOR_NAME, DEFAULT_TOPIC_ID
from loggers import logger

import logging
from typing import Optional, Tuple
from services.database import get_db_connection  # 确保引用你项目中连接 MySQL 的连接池或工具


CARD_PENDING_QUALITY = 3


class CardRepository:
    """证据卡片表 (evidence_card) 数据库操作封装"""

    @staticmethod
    def get_card_by_topic_and_title(topic_id: int, title: str) -> dict:
        """
        获取指定专区和标题的最新卡片
        替代: agent_tools.py (query_and_audit), generation_agent.py (generate_card) 中的查询逻辑
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute("""
                SELECT id, title, info, core_conclusion, status 
                FROM evidence_card 
                WHERE topic_id = %s AND title = %s 
                ORDER BY id DESC LIMIT 1
            """, (topic_id, title))
            return cursor.fetchone()
        except Exception as e:
            logger.error(f"获取卡片失败: {e}")
            return None
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_titles_after_id(last_id: int, limit: int = 5000, only_batch_cards: bool = True) -> list:
        """
        按主键增量拉取 status=1 的卡片标题（供标题去重缓存使用，走主键范围扫描）。
        :param only_batch_cards: True 只取系统批量生成的卡片（batch_id 非空）
        :return: [{'id':.., 'title':..}, ...]，失败返回空列表
        """
        conn = get_db_connection()
        cursor = None
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            sql = ("SELECT id, title FROM evidence_card "
                   "WHERE id > %s AND status = 1 AND title IS NOT NULL AND title <> ''")
            if only_batch_cards:
                sql += " AND batch_id IS NOT NULL AND batch_id <> ''"
            sql += " ORDER BY id LIMIT %s"
            cursor.execute(sql, (last_id, limit))
            return cursor.fetchall() or []
        except Exception as e:
            logger.error(f"[标题去重] 增量拉取标题失败 last_id={last_id}: {e}")
            return []
        finally:
            if cursor:
                cursor.close()
            conn.close()

    @staticmethod
    def get_card_status(card_id: int) -> Optional[dict]:
        """只查 id + status（标题去重回表确认用，不取 info 大字段）"""
        conn = get_db_connection()
        cursor = None
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute("SELECT id, status FROM evidence_card WHERE id = %s", (card_id,))
            return cursor.fetchone()
        finally:
            if cursor:
                cursor.close()
            conn.close()

    @staticmethod
    def get_card_by_id(card_id: int) -> dict:
        """
        根据卡片 ID 获取卡片信息
        替代: tools.py (generate_card_tool) 中针对重试复用和读取生成内容的查询逻辑
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute("""
                SELECT id, topic_id, title, info, core_conclusion, status
                FROM evidence_card
                WHERE id = %s
            """, (card_id,))
            return cursor.fetchone()
        except Exception as e:
            logger.error(f"获取卡片(ID:{card_id})失败: {e}")
            return None
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_card_id_by_info_id(info_id: int) -> Optional[int]:
        """
        由 evidence_info.id 反查对应的 evidence_card.id。

        主路径走关系表 evidence_card_info_relation；
        关系表没有记录时，回退到 evidence_card.info_id 这个冗余字段。

        :return: card_id；查不到返回 None
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute(
                """
                SELECT r.card_id
                FROM evidence_card_info_relation r
                JOIN evidence_card c ON c.id = r.card_id
                WHERE r.info_id = %s
                  AND c.status <> 0
                ORDER BY r.card_id DESC
                LIMIT 1
                """,
                (info_id,)
            )
            row = cursor.fetchone()
            if row and row.get("card_id"):
                return int(row["card_id"])

            # 兜底：老数据可能只写了 evidence_card.info_id，没进关系表
            cursor.execute(
                "SELECT id FROM evidence_card WHERE info_id = %s AND status <> 0 ORDER BY id DESC LIMIT 1",
                (info_id,)
            )
            row = cursor.fetchone()
            if row and row.get("id"):
                return int(row["id"])

            logger.warning(f"[DAO] info_id={info_id} 未关联任何卡片")
            return None
        except Exception as e:
            logger.error(f"[DAO] 由 info_id={info_id} 反查 card_id 失败: {e}")
            return None
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_cards_by_ids(card_ids: list, statuses=(1, 2)) -> list:
        """
        按指定的卡片 ID 列表查询卡片列表。

        等价于:
            SELECT id, title, batch_id FROM evidence_card
            WHERE id IN (%s, ...) AND status IN (%s, ...)
            ORDER BY id

        :param card_ids: 卡片 ID 列表，如 [1266363]
        :param statuses: 需要的状态集合，默认 (1, 2)
        :return: [{'id':.., 'title':..}, ...]，失败返回空列表
        """
        if not card_ids:
            return []

        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)

            # 构造 id 的占位符
            id_placeholders = ", ".join(["%s"] * len(card_ids))
            params = list(card_ids)

            sql = f"SELECT id, title, batch_id FROM evidence_card WHERE id IN ({id_placeholders})"

            # 如果有状态过滤，构造 status 的占位符
            if statuses:
                status_placeholders = ", ".join(["%s"] * len(statuses))
                sql += f" AND status IN ({status_placeholders})"
                params.extend(statuses)

            sql += " ORDER BY id"

            cursor.execute(sql, params)
            return cursor.fetchall() or []
        except Exception as e:
            logger.error(f"按卡片 ID 列表查询卡片失败 (card_ids={card_ids}): {e}")
            return []
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_cards_by_batch(batch_id: str, create_time_after: str = None, statuses=(1, 2)) -> list:
        """
        按批次 ID 查询卡片列表（供证据卡片 → Word 文章批量优化使用）。

        等价于:
            SELECT id, title FROM evidence_card
            WHERE batch_id = %s [AND create_time > %s] AND status IN (...)
            ORDER BY id

        :param batch_id: 批次 ID，如 'batch_demo'
        :param create_time_after: 可选，仅取该时间点之后创建的卡片，如 '2026-08-17 00:02:22'
        :param statuses: 需要的状态集合，默认 (1, 2)
        :return: [{'id':.., 'title':..}, ...]，失败返回空列表
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            placeholders = ", ".join(["%s"] * len(statuses))
            sql = "SELECT id, title, batch_id FROM evidence_card WHERE batch_id = %s"
            params = [batch_id]
            if create_time_after:
                sql += " AND create_time > %s"
                params.append(create_time_after)
            sql += f" AND status IN ({placeholders}) ORDER BY id"
            params.extend(statuses)
            cursor.execute(sql, params)
            return cursor.fetchall() or []
        except Exception as e:
            logger.error(f"按批次查询卡片失败 (batch_id={batch_id}): {e}")
            return []
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def update_card_batch_id(card_id: int, batch_id: str) -> bool:
        """
        更新卡片的批次 ID
        替代: agent_tools.py, audit.py, generation_agent.py 中的 batch_id 更新逻辑
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE evidence_card SET batch_id = %s WHERE id = %s",
                (batch_id, card_id)
            )
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"更新卡片(ID:{card_id})批次ID失败: {e}")
            conn.rollback()
            return False
        finally:
            cursor.close()
            conn.close()


    @staticmethod
    def update_card_score(card_id: int, score: int) -> bool:
        """
        更新卡片质检分数
        替代: nodes.py (quality_assurance_node) 中的实时落库逻辑
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE evidence_card SET score = %s WHERE id = %s",
                (score, card_id)
            )
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"更新卡片(ID:{card_id})分数失败: {e}")
            conn.rollback()
            return False
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def mark_card_quality_failed(card_id: int, score: int) -> None:
        with get_db_connection() as conn:
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE evidence_card SET status = 0, score = %s WHERE id = %s",
                        (score, card_id),
                    )
                    cursor.execute("""
                        UPDATE evidence_info i
                        JOIN evidence_card_info_relation r ON r.info_id = i.id
                        SET i.status = 0, i.update_time = NOW()
                        WHERE r.card_id = %s AND i.is_deleted = 0
                    """, (card_id,))
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    @staticmethod
    def delete_failed_cards(title: str, batch_id: str, exclude_card_id: int) -> int:
        """
        清理同标题、同批次的失败卡片（status=0 或 2）

        场景：
        1. 成功后清理之前的失败记录
        2. 最终放弃时清理所有失败记录
        清理同标题、同批次的失败卡片 (status=0 或 2)
        替代: nodes.py (cleanup_failed_cards) 中的删除废稿逻辑
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id FROM evidence_card
                WHERE title = %s AND batch_id = %s AND status IN (0, 2) AND id != %s
                """,
                (title, batch_id, exclude_card_id)
            )
            failed_cards = cursor.fetchall()

            if failed_cards:
                failed_ids = [row[0] for row in failed_cards]
                # 动态生成占位符 %s, %s, ...
                placeholders = ','.join(['%s'] * len(failed_ids))
                cursor.execute(
                    f"DELETE FROM evidence_card WHERE id IN ({placeholders})",
                    failed_ids
                )
                conn.commit()
                return len(failed_ids)
            return 0
        except Exception as e:
            logger.error(f"清理失败卡片异常: {e}")
            conn.rollback()
            return 0
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_today_processed_count() -> int:
        """
        统计今天真实生成的卡片数量（用于控制每日生成上限）
        条件: status IN (1, 2) 并且 create_time >= 今天零点
        """
        conn = get_db_connection()
        try:
            # 对于简单的 COUNT 查询，普通 cursor 即可
            cursor = conn.cursor()
            cursor.execute("""
                    SELECT COUNT(1) 
                    FROM evidence_card 
                    WHERE status IN (1, 2) 
                      AND create_time >= CURDATE()
                """)
            result = cursor.fetchone()
            return result[0] if result else 0
        except Exception as e:
            logger.error(f"获取今日卡片生成数量失败: {e}")
            # 如果查询失败，返回一个极大的值，防止在异常情况下无限生成打爆数据库
            return 9999
        finally:
            cursor.close()
            conn.close()


class TopicRepository:
    """证据专区表 (evidence_topic) 数据库操作封装"""

    @staticmethod
    def get_topic_by_id(topic_id: int) -> dict:
        """根据专区 ID 获取专区信息"""
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute(
                "SELECT id, title, `describe` FROM evidence_topic WHERE id = %s LIMIT 1",
                (topic_id,)
            )
            return cursor.fetchone()
        except Exception as e:
            logger.error(f"获取专区记录(ID:{topic_id})失败: {e}")
            return None
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_topics_for_match() -> list:
        """
        加载所有可参与自动匹配的专区（只取 id + title，不取 describe）。

        与 get_topics_limit 的区别：
          - 不加 LIMIT：原来写死 limit=2，19 个专区里只有 2 个进候选池，
            匹配结果基本是在两个不相干的专区里矮子里拔将军；
          - 过滤 is_deleted / status：避免卡片被分到已删除或还是草稿的专区；
          - 排除 DEFAULT_TOPIC_ID 指定的默认专区。

        :return: [{'id':.., 'title':..}, ...]
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute(
                """
                SELECT id, title
                FROM evidence_topic
                WHERE id != %s
                  AND is_deleted = 0
                  AND status = 1
                  AND title != ''
                ORDER BY id
                """,
                (DEFAULT_TOPIC_ID,)
            )
            return cursor.fetchall() or []
        except Exception as e:
            logger.error(f"获取可匹配专区列表失败: {e}")
            return []
        finally:
            cursor.close()
            conn.close()

    @staticmethod
    def get_topics_limit(limit: int = 2) -> list:
        """
        获取专区记录
        替代: matcher.py (load_topic_data) 中的初始化查询逻辑
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute(
                "SELECT id, title, `describe` FROM evidence_topic WHERE id != %s LIMIT %s",
                (DEFAULT_TOPIC_ID, limit)
            )
            return cursor.fetchall()
        except Exception as e:
            logger.error(f"获取专区记录失败: {e}")
            return []
        finally:
            cursor.close()
            conn.close()


    @staticmethod
    def get_topics() -> list:
        """
        查询所有describe、title
        """
        conn = get_db_connection()
        try:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute(
                "SELECT id, title, `describe` FROM evidence_topic "
                "WHERE is_deleted = 0 AND status = 1 ORDER BY id"
            )
            return cursor.fetchall()
        except Exception as e:
            logger.error(f"获取专区记录失败: {e}")
            return []
        finally:
            cursor.close()
            conn.close()


class EvidenceCardDAO:

    @staticmethod
    def insert_evidence_card_shell(topic_id: int, title: str) -> int:
        """
        步骤 1：插入证据卡片占位壳，返回自增 card_id
        """
        sql = """
            INSERT INTO evidence_card (topic_id, title, create_time, status)
            VALUES (%s, %s, NOW(), %s)
        """
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, (topic_id, title, CARD_PENDING_QUALITY))
                card_id = cursor.lastrowid
            conn.commit()
        return card_id

    @staticmethod
    def prepare_evidence_card_for_regenerate(card_id: int, topic_id: int, title: str) -> bool:
        """
        重新生成场景：复用已有卡片壳，不新建。

        会把标题（以及有效的 topic_id）刷成本次生成的值，并把 status 复位为 1；
        info / core_conclusion 交由后续 update_evidence_card_info 覆盖。

        :return: True 表示卡片存在且已复用；False 表示卡片不存在，调用方应回退到新建流程
        """
        try:
            with get_db_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id FROM evidence_card WHERE id = %s LIMIT 1", (card_id,))
                    if not cursor.fetchone():
                        logger.warning(f"[DAO] 重新生成失败：card_id={card_id} 不存在")
                        return False

                    if topic_id and int(topic_id) > 0:
                        cursor.execute(
                            "UPDATE evidence_card SET topic_id = %s, title = %s, status = 1 WHERE id = %s",
                            (topic_id, title, card_id)
                        )
                    else:
                        cursor.execute(
                            "UPDATE evidence_card SET title = %s, status = 1 WHERE id = %s",
                            (title, card_id)
                        )
                conn.commit()
            logger.info(f"[DAO] 重新生成：复用已有卡片壳 card_id={card_id}, title={title}")
            return True
        except Exception as e:
            logger.error(f"[DAO] 复用卡片壳失败 card_id={card_id}: {e}")
            return False

    @staticmethod
    def update_evidence_card_info(card_id: int, info_json_str: str, core_conclusion_text: str):
        """
        步骤 4：写回生成的实际内容和核心结论
        """
        sql = """
            UPDATE evidence_card
               SET core_conclusion = %s,
                   info = %s
             WHERE id = %s
        """
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, (core_conclusion_text, info_json_str, card_id))
            conn.commit()

    @staticmethod
    def update_evidence_card_status(card_id: int, status: int):
        """
        步骤 5：回写审查状态 (1: 通过, 2: 残缺)
        """
        sql = "UPDATE evidence_card SET status = %s WHERE id = %s"
        try:
            with get_db_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(sql, (status, card_id))
                conn.commit()
        except Exception as e:
            logger.warning(f"[DAO] 更新 evidence_card status 失败 (可能是老表结构缺少 status 列): {e}")

    @staticmethod
    def delete_evidence_card(card_id: int):
        """
        步骤 7：生成异常时清理空壳卡片
        """
        sql = "DELETE FROM evidence_card WHERE id = %s"
        try:
            with get_db_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(sql, (card_id,))
                conn.commit()
            logger.info(f"[DAO] 已清理异常空壳卡片 card_id={card_id}")
        except Exception as e:
            logger.error(f"[DAO] 清理卡片失败 card_id={card_id}: {e}")

    @staticmethod
    def get_user_name_by_id(user_id: Optional[int]) -> str:
        """
        从 sys_user 表获取发布人昵称/用户名，无则返回默认官方名
        """
        if not user_id:
            return DEFAULT_AUTHOR_NAME
        sql = "SELECT user_name FROM sys_user WHERE user_id = %s LIMIT 1"
        try:
            with get_db_connection() as conn:
                with conn.cursor(pymysql.cursors.DictCursor) as cursor:
                    cursor.execute(sql, (user_id,))
                    row = cursor.fetchone()
                    if row and row.get("user_name"):
                        return row["user_name"]
        except Exception as e:
            logger.warning(f"[DAO] 查询发布人昵称失败 user_id={user_id}: {e}")
        return DEFAULT_AUTHOR_NAME

    @staticmethod
    def get_topic_review_expert(topic_id: Optional[int]) -> Optional[dict]:
        """
        查询专区绑定的审核专家（evidence_topic_expert_relation -> evidence_expert）

        一个专家可以审核多张卡片，因此不做"是否已占用"的过滤。
        专区绑定多个专家时，按当前待审核数量最少的优先分配（负载均衡），
        数量相同再按 r.sort、e.id 排序，保证结果稳定。

        ⚠ 字段语义（容易搞错，改过一次）：
          evidence_info.review_user_id 存的是 **evidence_expert.id**，
          不是 sys_user.user_id。字段名带 user 纯属历史遗留，没有改名。
          要拿专家的平台账号，用 evidence_expert.user_id 再去关联 sys_user。

        返回 {"expert_id": xxx, "user_id": xxx, "name": "xxx"}；
        专区未绑定专家、或专家已停用/删除时返回 None。
        """
        if not topic_id:
            return None

        sql = """
            SELECT e.id   AS expert_id,
                   e.user_id,
                   e.name,
                   (SELECT COUNT(1)
                      FROM evidence_info i
                     WHERE i.review_user_id = e.id
                       AND i.is_deleted = 0
                       AND i.status = 2) AS pending_count
            FROM evidence_topic_expert_relation r
            JOIN evidence_expert e
              ON e.id = r.expert_id
            WHERE r.topic_id = %s
              AND r.status = 1
              AND e.status = 1
              AND e.is_deleted = 0
            ORDER BY pending_count ASC, r.sort ASC, e.id ASC
            LIMIT 1
        """
        try:
            with get_db_connection() as conn:
                with conn.cursor(pymysql.cursors.DictCursor) as cursor:
                    cursor.execute(sql, (topic_id,))
                    row = cursor.fetchone()
                    logger.info(f"[DAO] 专区审核专家查询结果 topic_id={topic_id}, row={row}")
                    if row and row.get("expert_id"):
                        return {
                            "expert_id": row["expert_id"],
                            "user_id": row.get("user_id"),
                            "name": row.get("name") or "",
                        }
        except Exception as e:
            logger.warning(f"[DAO] 查询专区审核专家失败 topic_id={topic_id}: {e}")
        return None

    @staticmethod
    def get_evidence_info_status(info_id: int) -> Optional[int]:
        """
        读取 evidence_info 当前状态（0草稿 1已发布 2审核中 3重新生成中）。

        :return: status；记录不存在或查询失败返回 None
        """
        try:
            with get_db_connection() as conn:
                with conn.cursor(pymysql.cursors.DictCursor) as cursor:
                    cursor.execute(
                        "SELECT status FROM evidence_info WHERE id = %s LIMIT 1", (info_id,)
                    )
                    row = cursor.fetchone()
                    if row is not None and row.get("status") is not None:
                        return int(row["status"])
        except Exception as e:
            logger.error(f"[DAO] 读取 evidence_info 状态失败 info_id={info_id}: {e}")
        return None

    @staticmethod
    def update_evidence_info_status_by_id(info_id: int, status: int) -> bool:
        """
        按 evidence_info.id 直接更新状态（重新生成流程用：开始置 3，结束还原）。
        只动 status 和 update_time，不碰 review_user_id / review_by。
        """
        try:
            with get_db_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE evidence_info SET status = %s, update_time = NOW() WHERE id = %s",
                        (status, info_id)
                    )
                conn.commit()
            logger.info(f"[DAO] evidence_info 状态已更新 info_id={info_id}, status={status}")
            return True
        except Exception as e:
            logger.error(f"[DAO] 更新 evidence_info 状态失败 info_id={info_id}, status={status}: {e}")
            return False

    @staticmethod
    def republish_card_transaction(topic_id: int, card_id: int, card_title: str, core_conclusion_text: str,
                                   user_id: Optional[int]) -> Optional[int]:
        """
        重新生成场景：更新卡片已关联的 evidence_info，不新建记录。

        只覆盖 name / summary / update_by / update_time；
        status、review_user_id、review_by、topic_id 一律保持原样不动。

        :return: 更新到的 info_id；找不到关联记录时返回 None，由调用方决定是否回退到新建
        """
        find_sql = """
            SELECT i.id AS info_id
            FROM evidence_info i
            JOIN evidence_card_info_relation r ON r.info_id = i.id
            WHERE r.card_id = %s
              AND i.is_deleted = 0
            ORDER BY i.id DESC
            LIMIT 1
        """
        update_sql = """
            UPDATE evidence_info
               SET name = %s,
                   summary = %s,
                   update_by = %s,
                   update_time = NOW()
             WHERE id = %s
        """
        author_name = EvidenceCardDAO.get_user_name_by_id(user_id)

        with get_db_connection() as conn:
            try:
                with conn.cursor(pymysql.cursors.DictCursor) as cursor:
                    cursor.execute(find_sql, (card_id,))
                    row = cursor.fetchone()
                    if not row or not row.get("info_id"):
                        logger.warning(f"[DAO] 重新生成：card_id={card_id} 未关联 evidence_info，无法更新")
                        return None

                    info_id = row["info_id"]
                    cursor.execute(update_sql, (card_title, core_conclusion_text, author_name, info_id))

                conn.commit()
                logger.info(f"[DAO] 卡片重新生成已更新: card_id={card_id}, info_id={info_id}（状态与审核人保持原样）")
                return info_id
            except Exception as e:
                conn.rollback()
                logger.exception(f"[DAO] 重新生成更新事务失败，已回滚: card_id={card_id}, err={e}")
                raise e

    @staticmethod
    def publish_card_transaction(topic_id: int, card_id: int, card_title: str, core_conclusion_text: str,
                                 user_id: Optional[int], card_batch_id: Optional[str] = None,
                                 *, quality_score: Optional[int] = None) -> int:
        """
        步骤 6：发布卡片（事务操作）
        依次写入：
        1. evidence_info
        2. evidence_card_info_relation
        3. evidence_statistics

        审核人逻辑：
        - 专区绑定了可用专家 -> 写入 review_user_id / review_by，status = 2（审核中）
        - 未查询到专家       -> review_user_id / review_by 置空，status = 1（已发布）
        - 命中 config.REVIEW_OVERRIDES（专区 + 卡片批次）-> 按配置写固定专家、审核通过时间 review_time，
          status 按配置（1 已发布）；优先级高于上面两条，没命中的卡片逻辑不变
        """
        from services.review_override import resolve_review_override, compute_review_time

        author_name = EvidenceCardDAO.get_user_name_by_id(user_id)

        override = resolve_review_override(topic_id, card_batch_id)
        expert = None if override else EvidenceCardDAO.get_topic_review_expert(topic_id)
        if override:
            review_user_id = override["expert_id"]
            review_by = override["review_by"]
            info_status = int(override.get("status", 1))
        elif expert:
            # 写入的是 evidence_expert.id（不是 sys_user.user_id），
            # 与 evidence_info.review_user_id 的实际语义保持一致
            review_user_id = expert["expert_id"]
            review_by = expert["name"]
            info_status = 2  # 审核中
        else:
            review_user_id = None
            review_by = None
            info_status = 1  # 已发布

        insert_info_sql = """
            INSERT INTO evidence_info
              (topic_id, name, tags, summary, is_deleted, status,
               create_by, create_time, create_user_id,
               update_by, update_time, trace_info_id,
               review_user_id, review_by)
            VALUES (%s, %s, '证据卡片', %s, 0, %s,
                    %s, NOW(), %s,
                    %s, NOW(), '',
                    %s, %s)
        """
        # 命中审核配置时：create_time 取数据库当前时间（与原来 NOW() 同一时钟），review_time 据此推算后显式写入
        insert_info_review_sql = """
            INSERT INTO evidence_info
              (topic_id, name, tags, summary, is_deleted, status,
               create_by, create_time, create_user_id,
               update_by, update_time, trace_info_id,
               review_user_id, review_by, review_time)
            VALUES (%s, %s, '证据卡片', %s, 0, %s,
                    %s, %s, %s,
                    %s, %s, '',
                    %s, %s, %s)
        """
        insert_relation_sql = """
            INSERT INTO evidence_card_info_relation (card_id, info_id)
            VALUES (%s, %s)
        """
        insert_stat_sql = """
            INSERT INTO evidence_statistics (data_id, view_count)
            VALUES (%s, 0)
        """

        with get_db_connection() as conn:
            try:
                with conn.cursor() as cursor:
                    if quality_score is not None:
                        cursor.execute("SELECT status FROM evidence_card WHERE id = %s FOR UPDATE", (card_id,))
                        row = cursor.fetchone()
                        if row and row[0] == 1:
                            cursor.execute(
                                "SELECT info_id FROM evidence_card_info_relation WHERE card_id = %s LIMIT 1",
                                (card_id,),
                            )
                            existing = cursor.fetchone()
                            if existing or not topic_id:
                                return existing[0] if existing else 0
                        if not row or row[0] != CARD_PENDING_QUALITY:
                            raise ValueError(f"卡片不在待质检状态: card_id={card_id}")
                        cursor.execute(
                            "UPDATE evidence_card SET status = 1, score = %s WHERE id = %s",
                            (quality_score, card_id),
                        )
                        if not topic_id:
                            conn.commit()
                            return 0

                    # 1. 插入 evidence_info
                    review_time = None
                    if override:
                        cursor.execute("SELECT NOW()")
                        create_time = cursor.fetchone()[0]
                        review_time = compute_review_time(create_time)
                        cursor.execute(
                            insert_info_review_sql,
                            (topic_id, card_title, core_conclusion_text, info_status,
                             author_name, create_time, user_id,
                             author_name, create_time,
                             review_user_id, review_by, review_time)
                        )
                    else:
                        cursor.execute(
                            insert_info_sql,
                            (topic_id, card_title, core_conclusion_text, info_status,
                             author_name, user_id, author_name,
                             review_user_id, review_by)
                        )
                    info_id = cursor.lastrowid

                    # 2. 插入 relation 关系表
                    cursor.execute(insert_relation_sql, (card_id, info_id))

                    # 3. 初始化统计表
                    cursor.execute(insert_stat_sql, (info_id,))

                conn.commit()
                logger.info(
                    f"[DAO] 卡片发布成功: card_id={card_id}, info_id={info_id}, "
                    f"status={info_status}, review_user_id={review_user_id}, review_by={review_by}"
                    + (f", review_time={review_time}（批次 {card_batch_id} 命中审核配置）" if override else "")
                )
                return info_id
            except Exception as e:
                conn.rollback()
                logger.exception(f"[DAO] 发布事务执行失败，已回滚: card_id={card_id}, err={e}")
                raise e

# -*- coding: utf-8 -*-
"""
时间解析公共工具

统一把各种来源的时间字符串转成 13 位毫秒时间戳（int）。
支持的常见格式：
    '2026-05-31'
    '2026/05/31'
    '2026年05月31日'
    '2026-05-31 05:23:19'
    '2026-05-31 05:23'
    '2026年05月31日 05:23:19'
    '05-31 05:23'            （无年份，补当前年）
    已是时间戳：'1748600000' / '1748600000000' / 1748600000
    相对时间：'刚刚' '3分钟前' '2小时前' '昨天' '前天' '3天前'

解析失败统一返回 0（与项目里 published_time 默认 0 的约定一致），不抛异常，
避免单条时间解析失败打断整轮采集。
"""
import re
import time
import logging
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)


class TimeParseError(ValueError):
    """时间解析失败异常。当 parse_time(raise_on_error=True) 无法解析时抛出。"""
    pass


# 按从“信息最全”到“信息最少”的顺序尝试，命中即返回
_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y/%m/%d",
    "%Y年%m月%d日 %H:%M:%S",
    "%Y年%m月%d日 %H:%M",
    "%Y年%m月%d日",
    "%m-%d %H:%M",      # 无年份，下面单独补当前年
    "%m/%d %H:%M",
    "%m月%d日 %H:%M",
    "%m月%d日",
)

# 不含年份的格式，解析后需要把年份补成当前年
_NO_YEAR_FORMATS = {"%m-%d %H:%M", "%m/%d %H:%M", "%m月%d日 %H:%M", "%m月%d日"}


def _to_ms(dt: datetime) -> int:
    """datetime -> 13 位毫秒时间戳"""
    return int(dt.timestamp() * 1000)


def _parse_relative(text: str):
    """解析相对时间，命中返回 datetime，否则返回 None"""
    now = datetime.now()

    # 「今天/昨天/前天 + 可选的 时:分(:秒)」，如 '今天15:50' '昨天 09:30' '前天23:01:05'
    m = re.match(r"^(今天|今日|昨天|昨日|前天)\s*(?:(\d{1,2}):(\d{2})(?::(\d{2}))?)?$", text)
    if m:
        day_word = m.group(1)
        day_offset = {"今天": 0, "今日": 0, "昨天": 1, "昨日": 1, "前天": 2}[day_word]
        base = now - timedelta(days=day_offset)
        if m.group(2) is not None:
            hour = int(m.group(2))
            minute = int(m.group(3))
            second = int(m.group(4)) if m.group(4) else 0
            return base.replace(hour=hour, minute=minute, second=second, microsecond=0)
        # 只有日期词、没有时分，归到当天 0 点
        return base.replace(hour=0, minute=0, second=0, microsecond=0)

    if text in ("刚刚", "刚才"):
        return now

    m = re.match(r"^(\d+)\s*(秒|分钟|分|小时|时|天|日)前$", text)
    if not m:
        return None
    num = int(m.group(1))
    unit = m.group(2)
    if unit == "秒":
        return now - timedelta(seconds=num)
    if unit in ("分钟", "分"):
        return now - timedelta(minutes=num)
    if unit in ("小时", "时"):
        return now - timedelta(hours=num)
    if unit in ("天", "日"):
        return now - timedelta(days=num)
    return None


def parse_time(value, default: int = 0, raise_on_error: bool = False) -> int:
    """
    把时间字符串/数字解析为 13 位毫秒时间戳。

    Args:
        value: 时间字符串，或已是秒/毫秒的时间戳（str 或 int/float）
        default: 解析失败时的返回值，默认 0
        raise_on_error: 为 True 时，无法解析则抛 TimeParseError（调用方可据此跳过该条）；
                        为 False（默认）时，无法解析返回 default

    Returns:
        13 位毫秒时间戳（int）；无法解析且 raise_on_error=False 时返回 default

    Raises:
        TimeParseError: 当 raise_on_error=True 且无法解析时
    """
    def _fail():
        msg = f"无法解析时间格式: {value!r}"
        if raise_on_error:
            raise TimeParseError(msg)
        logger.warning(f"[parse_time] {msg}")
        return default

    if value is None:
        return _fail()

    # 已经是数字时间戳
    if isinstance(value, (int, float)):
        return _normalize_numeric(int(value), default)

    text = str(value).strip()
    if not text:
        return _fail()

    # 纯数字字符串：当作时间戳处理（10 位秒 / 13 位毫秒）
    if text.isdigit():
        return _normalize_numeric(int(text), default)

    # 相对时间
    dt = _parse_relative(text)
    if dt is not None:
        return _to_ms(dt)

    # ISO 8601 格式（带时区）：2026-06-22T00:00:00+08:00
    # 手动解析，比 fromisoformat 更可靠
    m = re.match(r'^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})([+-]\d{2}:\d{2}|Z)?$', text)
    if m:
        try:
            date_part = m.group(1)
            time_part = m.group(2)
            tz_part = m.group(3)

            # 解析日期和时间部分（忽略时区，当作本地时间）
            dt = datetime.strptime(f"{date_part} {time_part}", "%Y-%m-%d %H:%M:%S")

            # 如果有时区信息，需要调整（简单处理：忽略时区，因为大部分情况都是+08:00）
            # 如果需要严格处理时区，可以用 dateutil 库
            return _to_ms(dt)
        except ValueError:
            pass

    # 标准格式逐个尝试
    for fmt in _FORMATS:
        try:
            dt = datetime.strptime(text, fmt)
        except ValueError:
            continue
        if fmt in _NO_YEAR_FORMATS:
            dt = dt.replace(year=datetime.now().year)
        return _to_ms(dt)

    return _fail()


def _normalize_numeric(num: int, default: int) -> int:
    """把秒/毫秒时间戳统一成 13 位毫秒，明显异常的值返回 default"""
    if num <= 0:
        return default
    # 10 位 -> 秒，13 位 -> 毫秒；其它位数按数量级粗略归一
    if num < 10 ** 11:          # 秒级（10 位及以下）
        return num * 1000
    if num < 10 ** 14:          # 毫秒级（13 位）
        return num
    # 微秒等更大的，截到毫秒
    return num // (10 ** (len(str(num)) - 13))


def format_time(timestamp, fmt: str = "%Y-%m-%d %H:%M:%S", default: str = "") -> str:
    """
    把时间戳转为格式化字符串。

    Args:
        timestamp: 13 位毫秒时间戳（int），或 10 位秒时间戳（自动识别）
        fmt: strftime 格式字符串，默认 "%Y-%m-%d %H:%M:%S"
        default: 时间戳无效时返回的默认值，默认空字符串

    Returns:
        格式化后的时间字符串；时间戳 <=0 或无效时返回 default

    Examples:
        >>> format_time(1780176199000)
        '2026-05-31 05:23:19'
        >>> format_time(1780176199)  # 10位秒，自动处理
        '2026-05-31 05:23:19'
        >>> format_time(0)
        ''
        >>> format_time(1780176199000, "%Y年%m月%d日")
        '2026年05月31日'
    """
    if not timestamp or timestamp <= 0:
        return default

    try:
        # 归一化到 13 位毫秒
        ts_ms = _normalize_numeric(int(timestamp), 0)
        if ts_ms <= 0:
            return default

        # 转为 datetime 并格式化
        dt = datetime.fromtimestamp(ts_ms / 1000.0)
        return dt.strftime(fmt)
    except (ValueError, OSError, OverflowError) as e:
        logger.warning(f"[format_time] 时间戳格式化失败: {timestamp}, {e}")
        return default


if __name__ == "__main__":
    # 简单自测
    print("=== parse_time 测试 ===")
    samples = [
        "2026-05-31",
        "2026/05/31",
        "2026年05月31日",
        "2026-05-31 05:23:19",
        "2026-05-31 05:23",
        "2026年05月31日 05:23:19",
        "05-31 05:23",
        "1748600000",
        "1748600000000",
        1748600000,
        "3小时前",
        "30分钟前",
        "1小时前",
        "今天15:50",
        "今天 15:50",
        "昨天09:30",
        "前天23:01:05",
        "今日",
        "昨天",
        "刚刚",
        "无效时间",
        "",
        None,
    ]
    for s in samples:
        print(f"{s!r:30} -> {parse_time(s)}")

    print("\n=== format_time 测试 ===")
    ts_samples = [
        1780176199000,          # 13位毫秒
        1780176199,             # 10位秒
        0,                      # 无效
        -1,                     # 无效
        None,                   # 无效
    ]
    for ts in ts_samples:
        print(f"{ts!r:20} -> {format_time(ts)!r}")

    # 自定义格式
    print(f"\n自定义格式: {format_time(1780176199000, '%Y年%m月%d日 %H:%M')}")

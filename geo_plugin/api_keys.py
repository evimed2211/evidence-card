# -*- coding: utf-8 -*-
"""
本地 API Key 管理，供 HTTP API 和 MCP 客户端使用。

key 形如 gek_<43 位随机字符>，只在创建时显示一次。key 文件（GEO_API_KEYS_FILE，默认 secrets/geo_api_keys.txt）
每行一把，只存哈希：
    <sha256(key)>  <user_id>  <key_id>  <说明>
user_id 是本地部署的业务用户标识，任务和任务列表按它归属。
文件改了会自动重新读取，吊销 key 不用重启服务。

命令行：
    python -m geo_plugin.api_keys create --user-id YOUR_USER_ID --label "local-development" [--out ~/geo.key]
    python -m geo_plugin.api_keys list
    python -m geo_plugin.api_keys revoke --key-id gk_xxxxxxxx
"""
import argparse
import hashlib
import os
import re
import secrets
import sys
import threading
from typing import Dict, List, Optional

KEY_PREFIX = "gek_"
_KEY_SHAPE = re.compile(r"^gek_[A-Za-z0-9_-]{43}$")
_USER_ID = re.compile(r"^[A-Za-z0-9_.@-]{1,64}$")
_BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def default_keys_file() -> str:
    """GEO_API_KEYS_FILE；相对路径按项目根目录算（服务和命令行从哪个目录启动都读同一个文件）"""
    path = os.path.expanduser(os.getenv("GEO_API_KEYS_FILE", "").strip() or os.path.join("secrets", "geo_api_keys.txt"))
    return path if os.path.isabs(path) else os.path.join(_BASE_DIR, path)


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


class ApiKeyFile:
    """读 key 文件（按修改时间自动重读）。"""

    def __init__(self, path: Optional[str] = None):
        self.path = path or default_keys_file()
        self._lock = threading.Lock()
        self._mtime: Optional[float] = None
        self._entries: Dict[str, Dict[str, str]] = {}

    def _load(self) -> Dict[str, Dict[str, str]]:
        try:
            mtime = os.path.getmtime(self.path)
        except OSError:
            self._mtime, self._entries = None, {}
            return self._entries
        with self._lock:
            if mtime != self._mtime:
                entries: Dict[str, Dict[str, str]] = {}
                with open(self.path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line or line.startswith("#"):
                            continue
                        parts = line.split(None, 3)
                        if len(parts) < 3 or not re.fullmatch(r"[a-f0-9]{64}", parts[0]):
                            continue
                        entries[parts[0]] = {"user_id": parts[1], "key_id": parts[2], "label": parts[3] if len(parts) > 3 else ""}
                self._entries, self._mtime = entries, mtime
            return self._entries

    def verify(self, key: Optional[str]) -> Optional[Dict[str, str]]:
        """key 有效返回 {user_id, key_id, label}，否则 None。"""
        if not key or not _KEY_SHAPE.match(key):
            return None
        return self._load().get(hash_key(key))

    def entries(self) -> List[Dict[str, str]]:
        return list(self._load().values())

    def create(self, user_id: str, label: str = "") -> Dict[str, str]:
        if not _USER_ID.match(user_id or ""):
            raise ValueError("user_id 只能是 1–64 位字母、数字和 _ . @ -")
        label = re.sub(r"\s+", " ", label or "").strip()[:200]
        key = KEY_PREFIX + secrets.token_urlsafe(32)
        key_id = "gk_" + secrets.token_hex(4)
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        new_file = not os.path.exists(self.path)
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as f:
            if new_file:
                f.write("# GEO 内容生成插件的 API key（只存哈希）：sha256  user_id  key_id  说明\n")
            f.write(f"{hash_key(key)}  {user_id}  {key_id}  {label}\n")
        os.chmod(self.path, 0o600)
        return {"key": key, "key_id": key_id, "user_id": user_id}

    def revoke(self, key_id: str) -> bool:
        if not os.path.exists(self.path):
            return False
        with open(self.path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        kept = [line for line in lines if not (len(line.split()) >= 3 and line.split()[2] == key_id)]
        if len(kept) == len(lines):
            return False
        tmp = self.path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.writelines(kept)
        os.replace(tmp, self.path)
        return True


_default: Optional[ApiKeyFile] = None


def default_key_file() -> ApiKeyFile:
    global _default
    if _default is None or _default.path != default_keys_file():
        _default = ApiKeyFile()
    return _default


def user_from_authorization(header: Optional[str], keys: Optional[ApiKeyFile] = None) -> Optional[Dict[str, str]]:
    """从 Authorization: Bearer gek_… 找到 key 代表的用户；不是插件 key 返回 None。"""
    match = re.match(r"^\s*Bearer\s+(\S+)\s*$", header or "", re.I)
    if not match:
        return None
    return (keys or default_key_file()).verify(match.group(1))


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m geo_plugin.api_keys", description="管理 GEO 内容生成插件的 API key")
    parser.add_argument("--file", help="key 文件（默认 GEO_API_KEYS_FILE 或 secrets/geo_api_keys.txt）")
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("create", help="发一把新 key（只显示一次）")
    create.add_argument("--user-id", required=True, help="这把 Key 对应的本地业务用户 ID")
    create.add_argument("--label", default="", help="说明，例如「local-development」")
    create.add_argument("--out", help="把 key 写进这个文件（权限 600），不在屏幕上显示")
    sub.add_parser("list", help="列出已发的 key（不显示 key 本身）")
    revoke = sub.add_parser("revoke", help="吊销一把 key")
    revoke.add_argument("--key-id", required=True)
    args = parser.parse_args(argv)
    keys = ApiKeyFile(os.path.expanduser(args.file) if args.file else None)
    if args.command == "create":
        created = keys.create(args.user_id, args.label)
        if args.out:
            out = os.path.expanduser(args.out)
            fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(created["key"] + "\n")
            print(f"已创建 {created['key_id']}（user_id={created['user_id']}），key 写入 {out}（权限 600）")
        else:
            print(f"已创建 {created['key_id']}（user_id={created['user_id']}）。下面这串只显示一次，请私下交给使用者：\n{created['key']}")
        return 0
    if args.command == "list":
        entries = keys.entries()
        if not entries:
            print(f"还没有 key（{keys.path}）")
        for entry in entries:
            print(f"{entry['key_id']}\t{entry['user_id']}\t{entry['label']}")
        return 0
    if args.command == "revoke":
        print(f"已吊销 {args.key_id}" if keys.revoke(args.key_id) else f"没有找到 {args.key_id}")
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())

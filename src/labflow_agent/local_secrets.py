"""工作区本地密钥与 dotenv 写入。拒绝路径别名、重解析点和共享硬链接。"""

from __future__ import annotations

import io
import os
import re
import secrets
import stat
import tempfile
from pathlib import Path

from dotenv import dotenv_values
from dotenv.parser import parse_stream


def checked_path(path: Path) -> Path:
    if ".." in path.parts:
        raise ValueError("工作区路径不可包含上级目录")
    original = path.expanduser().absolute()
    try:
        for item in (*reversed(original.parents), original):
            try:
                info = item.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(info.st_mode) or (
                getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            ):
                raise ValueError("拒绝使用符号链接或联接点")
            if not stat.S_ISDIR(info.st_mode) and (
                item != original or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            ):
                raise ValueError("凭据必须位于独立普通文件中")
    except OSError:
        raise ValueError("无法安全检查本地路径") from None
    return original


def operator_key(workspace: Path, configured: str) -> str:
    if configured:
        return configured
    path = checked_path(workspace / "data" / "operator.key")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        key = checked_path(path).read_text(encoding="ascii").strip()
        if not re.fullmatch(r"[a-zA-Z0-9_-]{43}", key):
            raise ValueError("本地操作者凭据无效") from None
        return key
    key = secrets.token_urlsafe(32)
    with os.fdopen(fd, "w", encoding="ascii") as stream:
        stream.write(key + "\n")
    return key


def persist_config(workspace: Path, updates: dict[str, str]) -> None:
    if any(name.upper() in updates for name in os.environ):
        raise ValueError("进程环境已覆盖模型配置，请在同一来源管理整组配置")
    path = checked_path(workspace / ".env")
    source = path if path.exists() else checked_path(workspace / ".env.example")
    old = source.read_text(encoding="utf-8-sig") if source.is_file() else ""
    # parser 按完整 binding 处理 export、空行、注释、重复键及多行值。
    lines: list[str] = []
    for binding in parse_stream(io.StringIO(old)):
        if binding.error:
            raise ValueError(".env 含无效配置，已取消写入")
        if binding.key not in updates:
            lines.append(binding.original.string)
    result = "".join(lines).rstrip("\n") + "\n"
    for key, value in updates.items():
        if any(ch in value for ch in "\r\n\x00") or "$" + "{" in value:
            raise ValueError("配置不能包含换行、控制字符或变量插值")
        if not re.fullmatch(r"[a-zA-Z0-9:/._+-]*", value):
            value = "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
        result += f"{key}={value}\n"
    parsed = dotenv_values(stream=io.StringIO(result))
    if any(parsed.get(k) != val for k, val in updates.items()):
        raise ValueError("配置无法无损写入，已取消")
    fd, name = tempfile.mkstemp(prefix=".env.", suffix=".tmp", dir=workspace)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as outfile:
            outfile.write(result)
            outfile.flush()
            os.fsync(outfile.fileno())
        os.replace(checked_path(Path(name)), checked_path(path))
    finally:
        Path(name).unlink(missing_ok=True)

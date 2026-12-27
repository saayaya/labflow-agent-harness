"""限定根目录内的 Markdown 读写。打开后核对文件身份，写入前检查父目录并原子替换。"""

from __future__ import annotations

import os
import stat
import tempfile
from pathlib import Path

from labflow_agent.harness.guardrails import check_no_symlink_components


def _verify(path: Path, root: Path, handle: int) -> os.stat_result:
    check_no_symlink_components(path, root)
    opened = os.fstat(handle)
    if (
        not stat.S_ISREG(opened.st_mode)
        or opened.st_nlink != 1
        or not os.path.samestat(opened, path.lstat())
    ):
        raise ValueError("仅允许读取根目录内的普通独立文件")
    return opened


def read_markdown(path: Path, root: Path, *, metadata_only: bool = False) -> str:
    """正文按 UTF-8 原字节读取，L1 只解析文件顶部的 frontmatter。"""
    check_no_symlink_components(path, root)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode):
        raise ValueError("目标不是普通文件")
    with path.open("rb") as stream:
        if not os.path.samestat(before, _verify(path, root, stream.fileno())):
            raise ValueError("文件在读取前发生变化")
        if metadata_only:
            pieces: list[bytes] = []
            for line in stream:
                pieces.append(line)
                if (len(pieces) == 1) != (line.strip() == b"---"):
                    break
                if len(pieces) > 256:
                    raise ValueError("技能元数据过长")
            data = b"".join(pieces)
        else:
            data = stream.read()
        _verify(path, root, stream.fileno())
    return data.decode("utf-8")


def replace_markdown(path: Path, root: Path, body: str) -> None:
    check_no_symlink_components(path, root)
    parent = path.parent.lstat()
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=path.parent, suffix=".part", delete=False
    ) as stream:
        temporary = Path(stream.name)
        try:
            _verify(temporary, root, stream.fileno())
            stream.write(body.encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
            written = _verify(temporary, root, stream.fileno())
            stream.close()
            check_no_symlink_components(path, root)
            if not os.path.samestat(parent, path.parent.lstat()) or not os.path.samestat(
                written, temporary.lstat()
            ):
                raise ValueError("写入期间目录或文件发生变化")
            temporary.replace(path)
        finally:
            stream.close()
            # 父目录变化时宁可残留空临时文件，也不在不受信目录上执行清理。
            check_no_symlink_components(temporary, root)
            if os.path.samestat(parent, path.parent.lstat()):
                temporary.unlink(missing_ok=True)

"""模型出站边界。用户输入只可选择管理员明确批准的 API 根路径。"""

from __future__ import annotations

import asyncio
import ipaddress
import re
import socket
from urllib.parse import urlsplit

import httpx

OLLAMA = "http://127.0.0.1:11434/v1"
DEFAULT_ENDPOINTS = frozenset(
    {
        "https://api.deepseek.com/v1",
        "https://dashscope.aliyuncs.com/compatible-mode/v1",
        "https://api.moonshot.cn/v1",
        "https://api.openai.com/v1",
        OLLAMA,
    }
)


def endpoint(raw: str) -> str:
    if not raw.isascii() or re.search(r"[\x00-\x20\x7f?#@\\%]", raw):
        raise ValueError("模型地址只允许协议、主机和 API 路径")
    try:
        parsed = urlsplit(raw)
        host = parsed.hostname or ""
        port = parsed.port
    except ValueError:
        raise ValueError("模型地址格式无效") from None
    path = parsed.path.removesuffix("/")
    if not re.fullmatch(r"(?:/[A-Za-z0-9_-]+)*", path):
        raise ValueError("模型地址路径不合法")
    if raw.removesuffix("/") == OLLAMA:
        return OLLAMA
    if (
        parsed.scheme != "https"
        or port not in {None, 443}
        or not re.fullmatch(r"(?:[a-z0-9-]+\.)+[a-z]{2,63}", host)
        or parsed.netloc.lower() not in {host, host + ":443"}
        or host.endswith((".local", ".internal", ".localhost"))
    ):
        raise ValueError("云模型仅允许 HTTPS 公共域名，本机仅允许 Ollama 预设")
    return "https://" + host + path


def trusted_endpoint(raw: str, extra: str) -> str:
    target = endpoint(raw)
    if target not in DEFAULT_ENDPOINTS and target not in {
        endpoint(item.strip()) for item in extra.split(",") if item.strip()
    }:
        raise ValueError("此模型地址未经管理员批准，请先配置 LLM_ALLOWED_ENDPOINTS")
    return target


def credentials(
    *, target: str, previous: str, saved: str, supplied: str | None, clear: bool
) -> str:
    """显式清除优先。调用方传入已规范化且可信的地址。"""
    if clear:
        return ""
    if supplied and not re.fullmatch(r"[!-~]{1,256}", supplied):
        raise ValueError("密钥只能包含可打印的 ASCII 非空白字符")
    if target == OLLAMA:
        if supplied:
            raise ValueError("本机 Ollama 预设不发送密钥")
        return ""
    if supplied:
        return supplied
    if saved and previous != target:
        raise ValueError("更换模型端点需重新输入密钥，或勾选清除后无密钥连接")
    return saved


def check_model(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/+-]{0,119}", value):
        raise ValueError("请填写有效的模型名称，不允许空格或控制字符")
    return value


async def public_address(host: str) -> str:
    """仅将已核准的数字 IP 交给 TCP 层，TLS 仍校验原主机名。"""
    try:
        records = await asyncio.wait_for(
            asyncio.get_running_loop().getaddrinfo(host, 443, type=socket.SOCK_STREAM),
            timeout=4,
        )
    except (OSError, TimeoutError):
        raise httpx.ConnectError("模型域名解析失败") from None
    approved: list[str] = []
    for item in records:
        addr = ipaddress.ip_address(item[4][0])
        if (
            not addr.is_global
            or addr.is_multicast
            or addr.is_reserved
            or getattr(addr, "ipv4_mapped", None)
            or getattr(addr, "sixtofour", None)
            or getattr(addr, "teredo", None)
        ):
            raise httpx.ConnectError("模型地址解析到受限网络")
        approved.append(str(addr))
    if not approved:
        raise httpx.ConnectError("模型地址无有效记录")
    return approved[0]


class PinnedModelTransport(httpx.AsyncHTTPTransport):
    def __init__(self, base_url: str) -> None:
        self.base = endpoint(base_url)
        super().__init__(trust_env=False, retries=0)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        if str(url) not in (self.base + "/models", self.base + "/chat/completions"):
            raise httpx.ConnectError("拒绝向非预期模型路径发送请求")
        if self.base == OLLAMA:
            if "authorization" in request.headers:
                raise httpx.ConnectError("本机预设禁止发送凭据")
            return await super().handle_async_request(request)
        address = await public_address(url.host)
        pinned = httpx.Request(
            request.method,
            url.copy_with(host=address),
            headers=request.headers,
            stream=request.stream,
            extensions={**request.extensions, "sni_hostname": url.host},
        )
        return await super().handle_async_request(pinned)

"""Laptop pre-flight verifier for Render WSS (/pub/chat) BEFORE touching AI08.

Verifies (with strict TLS certificate verification ALWAYS enabled):
1. DNS resolution (A / AAAA records)
2. Valid TLS certificate, SNI, protocol version (TLSv1.2 / TLSv1.3), issuer & expiry
3. GET /health -> HTTP 200 JSON {"ok": true, "face_endpoint": "/pub/chat"}
4. WebSocket handshake on wss://<domain>/pub/chat -> HTTP 101 Switching Protocols
   (including optional X-Face-Proxy-Key / X-Proxy-Id authentication headers)
5. AI08 JSON protocol exchange (reg -> ret=reg) + WebSocket PING/PONG latency check

Usage:
    python tools/verify_render_wss.py --domain smart-bathroom-cloud-staging.onrender.com --sn ZXQL19027433
    python tools/verify_render_wss.py --url wss://smart-bathroom-cloud-staging.onrender.com/pub/chat --sn ZXQL19027433 --proxy-key "$env:SB_FACE_PROXY_KEY"
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import ssl
import sys
import time
from urllib.parse import urlparse

import aiohttp
from websockets.asyncio.client import connect


def check_dns(host: str, port: int) -> list[str]:
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    addrs = sorted({info[4][0] for info in infos})
    print(f"[1/5 DNS] PASS: {host} -> {', '.join(addrs)}")
    return addrs


def check_tls(host: str, port: int, timeout: float = 15.0) -> dict:
    # NEVER disable certificate verification! Always enforce real CA + hostname + SNI.
    ctx = ssl.create_default_context()
    with socket.create_connection((host, port), timeout=timeout) as raw:
        with ctx.wrap_socket(raw, server_hostname=host) as tls:
            version = tls.version()
            cipher = tls.cipher()
            cert = tls.getpeercert()
    subject = dict(x[0] for x in cert.get("subject", ()))
    issuer = dict(x[0] for x in cert.get("issuer", ()))
    not_after = cert.get("notAfter", "")
    sans = [val for kind, val in cert.get("subjectAltName", ()) if kind == "DNS"]
    print(
        f"[2/5 TLS] PASS: {version} cipher={cipher[0] if cipher else '?'} "
        f"CN={subject.get('commonName')} issuer={issuer.get('organizationName')} "
        f"expires={not_after} SANs={sans[:4]}"
    )
    return {"version": version, "cn": subject.get("commonName"), "expires": not_after}


async def check_health(scheme_http: str, host: str, port: int, timeout: float = 45.0) -> dict:
    default_port = 443 if scheme_http == "https" else 80
    netloc = host if port == default_port else f"{host}:{port}"
    url = f"{scheme_http}://{netloc}/health"
    ssl_arg = ssl.create_default_context() if scheme_http == "https" else False
    t0 = time.perf_counter()
    async with aiohttp.ClientSession() as session:
        async with session.get(url, ssl=ssl_arg, timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            body = await resp.json()
            elapsed_ms = (time.perf_counter() - t0) * 1000
            if resp.status != 200 or not body.get("ok"):
                raise RuntimeError(f"/health failed: status={resp.status} body={body}")
            print(
                f"[3/5 HEALTH] PASS: HTTP {resp.status} ({elapsed_ms:.0f}ms) mode={body.get('mode')} "
                f"safe_mode={body.get('safe_mode')} face_endpoint={body.get('face_endpoint')} "
                f"face_online={body.get('face_devices_online')}"
            )
            return body


async def check_wss_protocol(
    scheme_ws: str,
    host: str,
    port: int,
    path: str,
    sn: str,
    proxy_key: str = "",
    proxy_id: str = "verify-render-wss",
    timeout: float = 45.0,
) -> None:
    default_port = 443 if scheme_ws == "wss" else 80
    netloc = host if port == default_port else f"{host}:{port}"
    ws_url = f"{scheme_ws}://{netloc}{path}"
    ssl_arg = ssl.create_default_context() if scheme_ws == "wss" else None

    headers = {"X-Proxy-Id": proxy_id}
    if proxy_key:
        headers["X-Face-Proxy-Key"] = proxy_key

    t0 = time.perf_counter()
    async with connect(
        ws_url,
        ssl=ssl_arg,
        additional_headers=headers,
        open_timeout=timeout,
    ) as ws:
        handshake_ms = (time.perf_counter() - t0) * 1000
        status = getattr(ws.response, "status_code", None)
        reason = getattr(ws.response, "reason_phrase", "")
        upgrade = ws.response.headers.get("Upgrade", "") if ws.response else ""
        if status != 101:
            raise RuntimeError(f"Expected HTTP 101 Switching Protocols, got {status} {reason}")
        print(
            f"[4/5 HANDSHAKE] PASS: HTTP {status} {reason} (Upgrade={upgrade}) "
            f"url={ws_url} auth={'X-Face-Proxy-Key' if proxy_key else 'none'} latency={handshake_ms:.0f}ms"
        )

        # Protocol exchange: reg -> ret=reg
        await ws.send(json.dumps({"cmd": "reg", "sn": sn}))
        reg_raw = await asyncio.wait_for(ws.recv(), timeout=15)
        reg = json.loads(reg_raw)
        if reg.get("ret") != "reg":
            raise RuntimeError(f"Unexpected reg reply: {reg}")
        if reg.get("result") is not True:
            raise RuntimeError(f"Device reg rejected by server (check allowed_device_serials): {reg}")

        # Heartbeat check: WebSocket PING -> PONG
        tp = time.perf_counter()
        pong_waiter = await ws.ping(b"ai08-hb-test")
        await asyncio.wait_for(pong_waiter, timeout=15)
        ping_ms = (time.perf_counter() - tp) * 1000
        print(
            f"[5/5 PROTOCOL] PASS: reg(sn={sn!r}) -> result={reg.get('result')} "
            f"cloudtime={reg.get('cloudtime')!r} | PING/PONG={ping_ms:.0f}ms"
        )


async def run(args) -> int:
    if args.url:
        parsed = urlparse(args.url)
        scheme = parsed.scheme.lower()
        host = parsed.hostname or ""
        path = parsed.path or "/pub/chat"
        if scheme in {"wss", "https"}:
            scheme_ws, scheme_http = "wss", "https"
            port = parsed.port or 443
        elif scheme in {"ws", "http"}:
            scheme_ws, scheme_http = "ws", "http"
            port = parsed.port or 80
        else:
            raise ValueError(f"Unsupported scheme: {scheme}")
    else:
        host = args.domain.strip()
        port = args.port
        path = args.path
        scheme_ws = "ws" if args.insecure_local_ws else "wss"
        scheme_http = "http" if args.insecure_local_ws else "https"

    if not host:
        raise ValueError("Provide --domain or --url")

    timeout = float(getattr(args, "timeout", 45.0))
    proxy_key = str(getattr(args, "proxy_key", "") or os.environ.get("SB_FACE_PROXY_KEY", "")).strip()
    proxy_id = str(getattr(args, "proxy_id", "verify-render-wss") or "verify-render-wss").strip()

    check_dns(host, port)
    if scheme_ws == "wss":
        check_tls(host, port, timeout=min(timeout, 20.0))
    else:
        print("[2/5 TLS] SKIPPED (explicit --insecure-local-ws local non-TLS test)")
    await check_health(scheme_http, host, port, timeout=timeout)
    await check_wss_protocol(
        scheme_ws,
        host,
        port,
        path,
        args.sn,
        proxy_key=proxy_key,
        proxy_id=proxy_id,
        timeout=timeout,
    )
    print("\nALL 5 PRE-FLIGHT CHECKS PASSED. Backend is ready for face_proxy + physical AI08 testing.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Render WSS /pub/chat before testing AI08.")
    parser.add_argument("--domain", default="", help="Render hostname, e.g. smart-bathroom-cloud-staging.onrender.com")
    parser.add_argument("--url", default="", help="Full URL, e.g. wss://your-app.onrender.com/pub/chat")
    parser.add_argument("--port", type=int, default=443)
    parser.add_argument("--path", default="/pub/chat")
    parser.add_argument("--sn", default="ZXQL19027433", help="AI08 serial number for reg check")
    parser.add_argument("--proxy-key", default="", help="Optional X-Face-Proxy-Key (or set SB_FACE_PROXY_KEY env var)")
    parser.add_argument("--proxy-id", default="verify-render-wss", help="X-Proxy-Id header value")
    parser.add_argument("--timeout", type=float, default=45.0, help="Timeout in seconds (45s accommodates Render Free cold start)")
    parser.add_argument("--insecure-local-ws", action="store_true", help="Allow ws:// ONLY for localhost unit tests")
    args = parser.parse_args()
    try:
        return asyncio.run(run(args))
    except Exception as exc:
        print(f"\n[FAIL] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

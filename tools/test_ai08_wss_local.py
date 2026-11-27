"""Live HTTPS/WSS handshake tester for Timmy AI08 (and Render single-port verification).

Usage:
    d:\\Project_SmartBathroom\\Server\\.venv\\Scripts\\python.exe d:\\Project_SmartBathroom\\Server\\tools\\test_ai08_wss_local.py --port 443

What it does:
1. Generates a self-signed TLS cert for 192.168.137.1 / localhost in Server/server/.tls_test/
2. Starts face_bridge.py's aiohttp app on 127.0.0.1:8443 (HTTPS/WSS) and 127.0.0.1:8089 (HTTP/WS)
   with /pub/chat enabled and allowed_device_ips=["*"] (serial-authenticated).
3. Listens on 0.0.0.0:<port> (default 443), inspects the first 5 bytes of every incoming TCP
   connection from AI08 using a non-destructive read+replay forwarder:
     - 0x16 0x03 ... -> CONFIRMED TLS ClientHello (WSS/HTTPS!) -> forwards to HTTPS/WSS backend!
     - GET /pub/chat -> PLAIN HTTP/WS (NO TLS!) -> logs clearly & forwards to HTTP/WS backend!
"""
from __future__ import annotations

import argparse
import asyncio
import datetime
import ipaddress
import json
import ssl
import sys
from pathlib import Path

from aiohttp import web
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

ROOT = Path(__file__).resolve().parents[1]
SERVER_DIR = ROOT / "server"
sys.path.insert(0, str(SERVER_DIR))

from face_bridge import Bridge, Outbox, create_app, validate_config  # noqa: E402
from firestore_store import FirebaseStore  # noqa: E402


def ensure_self_signed_cert(cert_dir: Path, extra_ips: list[str]) -> tuple[Path, Path]:
    cert_dir.mkdir(parents=True, exist_ok=True)
    cert_path = cert_dir / "server.crt"
    key_path = cert_dir / "server.key"
    if cert_path.is_file() and key_path.is_file():
        return cert_path, key_path

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "smartbathroom.local")])
    now = datetime.datetime.now(datetime.timezone.utc)
    sans: list[x509.GeneralName] = [
        x509.DNSName("localhost"),
        x509.DNSName("smartbathroom.local"),
        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
        x509.IPAddress(ipaddress.ip_address("192.168.137.1")),
    ]
    for raw_ip in extra_ips:
        try:
            sans.append(x509.IPAddress(ipaddress.ip_address(raw_ip)))
        except ValueError:
            sans.append(x509.DNSName(raw_ip))

    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=365))
        .add_extension(x509.SubjectAlternativeName(sans), critical=False)
        .sign(key, hashes.SHA256())
    )
    key_path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return cert_path, key_path


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        while True:
            chunk = await reader.read(8192)
            if not chunk:
                break
            writer.write(chunk)
            await writer.drain()
    except (ConnectionError, asyncio.CancelledError, OSError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle_probe_client(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    tls_backend_port: int,
    plain_backend_port: int,
):
    peer = client_writer.get_extra_info("peername")
    peer_ip = peer[0] if peer else "unknown"
    try:
        first = await asyncio.wait_for(client_reader.read(16), timeout=10.0)
    except Exception as exc:
        print(f"[PROBE] ip={peer_ip} closed/timeout before sending bytes: {type(exc).__name__}", flush=True)
        client_writer.close()
        return

    if not first:
        print(f"[PROBE] ip={peer_ip} connected then closed with 0 bytes", flush=True)
        client_writer.close()
        return

    is_tls = len(first) >= 3 and first[0] == 0x16 and first[1] == 0x03
    if is_tls:
        print(
            f"[PROBE] ip={peer_ip} first_bytes={first[:6].hex()} -> DETECTED TLS ClientHello (WSS/HTTPS!)",
            flush=True,
        )
        target_port = tls_backend_port
    else:
        preview = first.decode("latin-1", errors="replace").replace("\r", "\\r").replace("\n", "\\n")
        print(
            f"[PROBE] ip={peer_ip} first_bytes={first[:6].hex()} ({preview!r}) -> DETECTED PLAIN HTTP/WS (NO TLS!)",
            flush=True,
        )
        target_port = plain_backend_port

    try:
        be_reader, be_writer = await asyncio.open_connection("127.0.0.1", target_port)
    except Exception as exc:
        print(f"[PROBE] backend connect error: {exc}", flush=True)
        client_writer.close()
        return

    be_writer.write(first)
    await be_writer.drain()
    await asyncio.gather(pipe(client_reader, be_writer), pipe(be_reader, client_writer), return_exceptions=True)


async def run_tester(config_path: Path, listen_port: int, extra_ips: list[str], duration_sec: int):
    cfg = json.loads(config_path.read_text(encoding="utf-8-sig"))
    cfg["allowed_device_ips"] = ["*"]
    validate_config(cfg)

    cert_path, key_path = ensure_self_signed_cert(SERVER_DIR / ".tls_test", extra_ips)
    ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_ctx.load_cert_chain(str(cert_path), str(key_path))

    bridge = Bridge(cfg, Outbox(SERVER_DIR / "face_outbox.sqlite3"), FirebaseStore(cfg, SERVER_DIR))
    app = create_app(bridge)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()

    tls_backend_port = 18443
    plain_backend_port = 18089
    await web.TCPSite(runner, "127.0.0.1", tls_backend_port, ssl_context=ssl_ctx).start()
    await web.TCPSite(runner, "127.0.0.1", plain_backend_port).start()

    probe_server = await asyncio.start_server(
        lambda r, w: handle_probe_client(r, w, tls_backend_port, plain_backend_port),
        "0.0.0.0",
        listen_port,
    )
    print(f"[WSS-TEST] Listening on 0.0.0.0:{listen_port} (auto-detects TLS wss:// vs plain ws://)", flush=True)
    print(f"[WSS-TEST] Allowed serials: {cfg['allowed_device_serials']} (any IP accepted)", flush=True)
    print(f"[WSS-TEST] TLS cert: {cert_path}", flush=True)
    print("[WSS-TEST] Waiting for AI08 connection on /pub/chat ...", flush=True)

    worker = asyncio.create_task(bridge.worker())
    try:
        async with probe_server:
            if duration_sec > 0:
                await asyncio.sleep(duration_sec)
            else:
                await asyncio.Future()
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        await runner.cleanup()
        await asyncio.to_thread(bridge.store.close)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=SERVER_DIR / "config.json")
    parser.add_argument("--port", type=int, default=443)
    parser.add_argument("--san", action="append", default=[])
    parser.add_argument("--duration", type=int, default=0, help="Auto-stop after N seconds (0 = forever)")
    args = parser.parse_args()
    try:
        asyncio.run(run_tester(args.config, args.port, args.san, args.duration))
    except KeyboardInterrupt:
        pass

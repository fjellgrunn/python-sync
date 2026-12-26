"""Two processes, one loopback link. All credentials and records are disposable."""

import argparse
import json
import multiprocessing
import socket
import subprocess
import tempfile
from pathlib import Path

from fjell_sync.peer import Replica
from fjell_sync.transport import Channel, Offer, Source, fingerprint

FIXTURE = json.loads((Path(__file__).parents[1] / "fixtures" / "build-84.json").read_text())


def disposable_tls(root: Path) -> None:
    """Generate a fresh local test trust root and two leaves with OpenSSL 3."""

    def openssl(*args):
        subprocess.run(
            ["openssl", *args], cwd=root, check=True, capture_output=True, timeout=20
        )

    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc"]
    openssl(
        "req",
        "-x509",
        *key,
        "-days",
        "1",
        "-subj",
        "/CN=Disposable",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
    )
    (root / "leaf.ext").write_text(
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
        "extendedKeyUsage=clientAuth,serverAuth\nsubjectAltName=DNS:localhost\n"
        "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid,issuer\n"
    )
    for serial, name in enumerate(("origin", "mobile"), start=2):
        openssl(
            "req",
            "-new",
            *key,
            "-subj",
            f"/CN={name}",
            "-keyout",
            name + ".key",
            "-out",
            name + ".csr",
        )
        openssl(
            "x509",
            "-req",
            "-days",
            "1",
            "-set_serial",
            str(serial),
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-extfile",
            "leaf.ext",
            "-in",
            name + ".csr",
            "-out",
            name + ".crt",
        )


def channel(root: Path, name: str) -> Channel:
    return Channel(root / "ca.crt", root / (name + ".crt"), root / (name + ".key"))


def origin(root, port):
    """Synthetic fixture is trusted here. Authenticate each real issuer first."""
    local = Replica(FIXTURE["scope"], FIXTURE["owners"], lambda: True, ids=True)
    tls = channel(root, "origin")
    grants = {fingerprint(root / "mobile.crt"): Offer(local, ids=True)}
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(10)
        port.send(listener.getsockname())
        port.close()
        for step in FIXTURE["steps"]:
            for row in step["send"]:
                local.accept(row["shard"], [row])
            if not tls.serve_once(listener, grants.get):
                raise RuntimeError("disconnected during test")


def demo(root: Path, *, feed: bool = False) -> None:
    disposable_tls(root)
    ctx = multiprocessing.get_context("spawn")
    reader, writer = ctx.Pipe(duplex=False)
    server = ctx.Process(target=origin, args=(root, writer))
    server.start()
    writer.close()
    try:
        with reader:
            if not reader.poll(10):
                raise RuntimeError("test listener unavailable")
            address = reader.recv()
        tls = channel(root, "mobile")
        scope = FIXTURE["scope"]
        owners = FIXTURE["owners"]
        source = Source(
            address,
            "localhost",
            fingerprint(root / "origin.crt"),
            tuple(owners),
            lambda: True,
            ids=True,
        )
        for step in FIXTURE["steps"]:
            device = Replica(scope, owners, lambda: True, ids=True, path=root / "device.db")
            required = step["required"]
            transfer = tls.pull(device, source, required, "ids")
            page = device.read(FIXTURE["view"], scope, required, "ids")
            answer = page["answer"]
            if transfer.next is not None or answer != step["expected"]:
                raise RuntimeError("fixture mismatch")
            if feed:
                # Synthetic host-to-host handoff only. Do not expose snapshots
                # directly to a model, diagnostics or an untrusted client.
                print(json.dumps({**page, "messages": device.snapshots(detail=True)}))
                device.close()
                continue
            device.close()
            print(
                json.dumps(
                    {
                        "step": step["name"],
                        "rows": transfer.received,
                        "sentBytes": transfer.sent_bytes,
                        "receivedBytes": transfer.received_bytes,
                        "confirmed": answer["confirmedCount"],
                        "gaps": answer["gaps"],
                    }
                )
            )
        server.join(10)
        if server.exitcode != 0:
            raise RuntimeError("test listener failed")
    finally:
        if server.is_alive():
            server.terminate()
            server.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feed", action="store_true", help="emit synthetic host JSONL")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        demo(Path(directory), feed=options.feed)

"""验证进度服务内网监听、配置覆盖与只读路由，输出不可覆盖的真实证据。"""
import argparse
from datetime import datetime, timezone
import hashlib
import http.client
import json
from pathlib import Path
import subprocess
import sys
import threading
from urllib.parse import urlsplit
import progress_tracker


def verify(root, base_url, destination):
    destination.mkdir(parents=True, exist_ok=False)
    checks = []
    target = urlsplit(base_url)
    if target.scheme != "http" or not target.hostname or target.port is None:
        raise ValueError("要求明确的HTTP地址和端口")

    def request(path, method="GET", host=target.hostname, port=target.port):
        connection = http.client.HTTPConnection(host, port, timeout=10)
        try:
            connection.request(method, path)
            response = connection.getresponse()
            return response.status, dict(response.getheaders()), response.read().decode("utf-8")
        finally:
            connection.close()

    def check(name, action):
        try:
            detail = action()
            checks.append(dict(name=name, success=True, detail=detail))
        except Exception as error:
            checks.append(dict(name=name, success=False, error=str(error)))

    def page():
        status, headers, body = request("/PROJECT_TODO.html")
        assert status == 200 and progress_tracker.DATA_MARKER in body
        assert headers["X-Content-Type-Options"] == "nosniff"
        return dict(http_status=status, content_bytes=len(body.encode("utf-8")))

    def api():
        status, _, body = request("/api/status")
        state = json.loads(body)
        assert status == 200 and state["total"] == len(state["tasks"])
        assert sum(state["states"].values()) == state["total"]
        return dict(http_status=status, total=state["total"], states=state["states"])

    def routes():
        statuses = {path: request(path)[0] for path in ("/documents/tasks", "/documents/plan", "/tools/progress_tracker.py", "/documents/../../README.md")}
        assert list(statuses.values()) == [200, 200, 404, 404]
        post = request("/api/status", "POST")[0]
        assert post == 501
        return dict(routes=statuses, post_status=post)

    def configured_binding():
        with progress_tracker.make_server(root, 0, True) as server:
            assert server.server_address[0] == target.hostname
            return dict(host=server.server_address[0], dynamic_port=server.server_port)

    def loopback_override():
        with progress_tracker.make_server(root, 0, True, "127.0.0.1") as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                assert server.server_address[0] == "127.0.0.1"
                assert request("/PROJECT_TODO.html", host="127.0.0.1", port=server.server_port)[0] == 200
                return dict(host=server.server_address[0], override_verified=True)
            finally:
                server.shutdown()
                thread.join(timeout=5)
                assert not thread.is_alive()

    def invalid_addresses():
        for host in ("localhost", "8.8.8.8", "0.0.0.0", "::1", "224.0.0.1"):
            try:
                server = progress_tracker.make_server(root, 0, True, host)
            except ValueError:
                continue
            server.server_close()
            raise AssertionError("不应接受监听地址：" + host)
        return dict(rejected=5)

    def listener():
        process = subprocess.run(["lsof", "-nP", "-iTCP:" + str(target.port), "-sTCP:LISTEN", "-Fpcn"], capture_output=True, text=True, check=True)
        names = [line[1:] for line in process.stdout.splitlines() if line.startswith("n")]
        assert names == [target.hostname + ":" + str(target.port)]
        return dict(addresses=names, raw=process.stdout)

    check("live_page", page)
    check("live_status_api", api)
    check("readonly_allowlisted_routes", routes)
    check("configuration_selects_lan_address", configured_binding)
    check("explicit_loopback_override", loopback_override)
    check("invalid_addresses_rejected", invalid_addresses)
    check("actual_listening_interface", listener)
    report = dict(schema_version=1, created_at=datetime.now(timezone.utc).isoformat(),
                  scope="内网地址监听、实际HTTP与API、只读路由、配置/参数覆盖；未在另一台机器实测。",
                  live_url=base_url, external_machine_verified=False, checks=checks,
                  source_sha256={str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
                                 for path in (root / "tools/progress_tracker.py", root / "tools/check_progress_network.py", root / "docs/progress/config.json")},
                  success=all(item["success"] for item in checks))
    (destination / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(dict(success=report["success"], checks=len(checks)), ensure_ascii=False))
    return 0 if report["success"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--url", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    sys.exit(verify(args.root.resolve(), args.url, args.output))

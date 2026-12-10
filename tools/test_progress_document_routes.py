"""进度服务运行中新增或移除允许文档时，路由必须立即使用当前目录。"""

from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

import progress_tracker


class ProgressDocumentRouteTest(unittest.TestCase):
    def test_live_document_allowlist_updates_without_restarting_server(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            document = root / "plan.md"
            document.write_text("最新计划", encoding="utf-8")
            documents = {}

            def settings(_):
                return {"host": "127.0.0.1", "port": 0}, {}, dict(documents)

            with patch.object(progress_tracker, "settings", side_effect=settings), \
                    patch.object(progress_tracker, "load_state", return_value={}):
                with progress_tracker.make_server(root, port=0) as server:
                    thread = threading.Thread(target=server.serve_forever, daemon=True)
                    thread.start()
                    base = "http://127.0.0.1:" + str(server.server_port)
                    try:
                        documents["new-plan"] = document
                        with urlopen(base + "/documents/new-plan", timeout=5) as response:
                            self.assertEqual(document.read_bytes(), response.read())
                            self.assertEqual("no-store", response.headers["Cache-Control"])
                        document.write_text("执行进度已更新", encoding="utf-8")
                        with urlopen(base + "/documents/new-plan", timeout=5) as response:
                            self.assertEqual(document.read_bytes(), response.read())
                        documents.clear()
                        for route in ["/documents/new-plan", "/documents/../plan.md"]:
                            with self.assertRaises(HTTPError) as error:
                                urlopen(base + route, timeout=5)
                            self.assertEqual(404, error.exception.code)
                    finally:
                        server.shutdown()
                        thread.join(timeout=5)
                        self.assertFalse(thread.is_alive())


if __name__ == "__main__":
    unittest.main()

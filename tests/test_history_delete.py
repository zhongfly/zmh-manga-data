import json
import tempfile
import unittest
from concurrent.futures import Future
from pathlib import Path
from unittest.mock import Mock, patch

from src import cli
from src.db import SqliteStore
from src.fetch import FetchError, FetchResult


class TestHistoryDelete(unittest.TestCase):
    def test_history_deletes_invalid_id_and_continues(self):
        for update in (cli._auto_update_history_data, cli._update_details, cli._update_all):
            for invalid in (0, "0", None, "", "abc", False, True, {}, [], -1, 0.5, "²", "9" * 5000):
                with self.subTest(mode=update.__name__, invalid=invalid), tempfile.TemporaryDirectory() as tmp:
                    store = SqliteStore(Path(tmp) / "test.sqlite3")
                    try:
                        ids = range(88251, 88256)
                        for cid in ids:
                            store.upsert_comic(cid, {"id": cid, "title": "旧标题", "aliases": ["旧别名"]})
                        store.commit()
                        outcomes = [
                            {"id": invalid, "title": "非空标题也应删除"},
                            FetchError("HTTP 请求失败"),
                            {"id": 88253, "title": " "},
                            {"id": "88254", "title": "新标题"},
                            {"title": "缺失 ID"},
                        ]
                        futures = {}
                        for cid, outcome in zip(ids, outcomes):
                            future = Future()
                            if isinstance(outcome, FetchError):
                                future.set_exception(outcome)
                            else:
                                future.set_result(FetchResult(status_code=200, detail=outcome))
                            futures[cid] = future
                        detail_pool = Mock()
                        detail_pool.submit.side_effect = futures.__getitem__
                        alias_futures = {cid: Future() for cid in ids}
                        alias_futures[88254].set_result(["新别名"])
                        alias_pool = Mock()
                        alias_pool.submit.side_effect = alias_futures.__getitem__
                        kwargs = {"detail_pool": detail_pool, "cfg": cli._parse_args([])}
                        if update is not cli._update_details:
                            kwargs["alias_pool"] = alias_pool
                        with patch.object(cli, "_sleep_between_requests"), patch.object(cli, "_sleep_after_error"), patch.object(cli, "_print_line"):
                            result = update(store, **kwargs)
                        self.assertIn(result, (None, 0))
                        rows = {cid: json.loads(raw) for cid, raw in store.iter_comics()}
                        self.assertEqual(set(rows), {88252, 88253, 88254})
                        self.assertEqual(rows[88252]["title"], "旧标题")
                        self.assertEqual(rows[88253]["title"], "旧标题")
                        self.assertEqual(rows[88254]["title"], "新标题")
                        expected_aliases = ["旧别名"] if update is cli._update_details else ["新别名"]
                        self.assertEqual(rows[88254]["aliases"], expected_aliases)
                        errors = store._conn.execute("SELECT comic_id, error, response_text FROM errors WHERE comic_id IN (?, ?) ORDER BY comic_id", (88251, 88255)).fetchall()
                        self.assertEqual([row[0] for row in errors], [88251, 88255])
                        for cid, error, response in errors:
                            self.assertIn("已删除漫画", error)
                            self.assertEqual(json.loads(response).get("id"), invalid if cid == 88251 else None)
                        self.assertFalse(store._conn.in_transaction)
                        if update is not cli._update_details:
                            self.assertTrue(alias_futures[88251].cancelled())
                            self.assertTrue(alias_futures[88255].cancelled())
                        if update is cli._auto_update_history_data:
                            self.assertEqual(store.get_meta(cli.META_KEY_HISTORY_NEXT_ID), "88251")
                    finally:
                        store.close()

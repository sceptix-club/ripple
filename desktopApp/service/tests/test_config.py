import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ripple_service.ai import prompt
from ripple_service.config import DEFAULTS, benchmark_questions, load_config, nearby_id
from ripple_service.jobs import format_reply


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "overrides.toml"

    def config(self, text):
        self.path.write_text(text, encoding="utf8")
        return load_config(self.path)

    def test_partial_overrides(self):
        cfg = self.config('model="custom"\nreply_bytes=20\nhistory_exchanges=1')
        self.assertEqual(cfg["workers"], DEFAULTS["workers"])
        self.assertEqual(load_config(self.path, "override")["model"], "override")
        self.assertLessEqual(len(format_reply("question", "🔥" * 40, cfg).encode()), 20)
        history = [("old", "old"), ("recent", "recent")]
        self.assertEqual(len(prompt("q", history, [], cfg)), 4)
        with self.assertRaises(ValueError):
            nearby_id(cfg)
        cfg["node_id"] = "ab" * 16
        self.assertEqual(nearby_id(cfg), cfg["node_id"])

    def test_reject_invalid_settings(self):
        for value in [
            "workers=false",
            "waiting=0",
            "unknown=2",
            "num_predict=9000",
            "reply_bytes=0",
            'ollama_url="https://example.org"',
        ]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.config(value)

    def test_benchmark_file(self):
        questions = self.path.with_suffix(".txt")
        questions.write_text("first\n\nsecond\n", encoding="utf8")
        self.assertEqual(
            benchmark_questions({"benchmark_file": str(questions)}), ["first", "second"]
        )

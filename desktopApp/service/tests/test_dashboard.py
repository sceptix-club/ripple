import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ripple_service.ai import AI, FAILURE
from ripple_service.config import ROOT, load_config
from ripple_service.dashboard import Dashboard
from ripple_service.jobs import Service


@unittest.skipUnless(
    os.getenv("RIPPLE_LIVE") == "1", "Set RIPPLE_LIVE=1 to run against local Ollama"
)
class LiveDashboardTests(unittest.IsolatedAsyncioTestCase):
    async def test_local_model_and_dashboard(self):
        config = load_config()
        ai = AI(config)
        self.addAsyncCleanup(ai.client.aclose)
        self.assertTrue(
            await ai.model_available(), "Configured Ollama model unavailable"
        )
        with TemporaryDirectory() as directory:
            service = Service(Path(directory) / "dashboard.sqlite", config, ai)
            try:
                app = Dashboard(service, ROOT / config["helper"])
                async with app.run_test(size=(100, 28)) as pilot:
                    await app.check_model()
                    self.assertEqual(app.model_state, "Ready")
                    self.assertEqual(app.table.row_count, 0)
                    await app.ask("What is the purpose of a message queue?")
                    self.assertNotIn(FAILURE, str(app.reply.content))
                    self.assertTrue(str(app.reply.content).split("\n", 1)[1].strip())
                    self.assertEqual(app.completed, 1)
                    await pilot.press("f4")
                    self.assertFalse(app.reply.content)
            finally:
                service.db.close()

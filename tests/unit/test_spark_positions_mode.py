"""Verify that driver modes select independent queries and preserve combined mode."""

import os
import sys
import unittest
from unittest.mock import Mock, patch

from spark import stream


class PositionsModeTest(unittest.TestCase):
    def run_application(self, option, *, standalone=False):
        args = ["spark.stream", "--source", "positions", "--trigger", "continuous", *option]
        env = {"IL14_SPARK_MASTER": "spark://cluster:17077", "IL14_SPARK_DRIVER_HOST": "driver"} if standalone else {}
        spark = Mock()
        with patch.object(sys, "argv", args), patch.dict(os.environ, env, clear=True), \
             patch.object(stream, "session", return_value=spark) as session, \
             patch.object(stream, "start_stream") as history, \
             patch.object(stream, "start_positions_serving_stream") as live, \
             patch.object(stream.signal, "signal"):
            stream.main()
        return spark, session, history, live

    def test_live_only_uses_two_standalone_executor_cores(self):
        _, session, history, live = self.run_application(["--positions-mode", "live"], standalone=True)
        self.assertEqual(session.call_args.kwargs["standalone_cores"], 2)
        self.assertEqual(session.call_args.args[0], "IL14 Live positions PostgreSQL")
        history.assert_not_called()
        live.assert_called_once()

    def test_history_only_runs_locally_without_a_postgres_query(self):
        _, session, history, live = self.run_application(["--positions-mode", "history"])
        self.assertEqual(session.call_args.args[0], "IL14 Silver positions Hudi history")
        self.assertNotIn("master", session.call_args.kwargs)
        history.assert_called_once()
        live.assert_not_called()

    def test_existing_flag_keeps_both_queries(self):
        spark, session, history, live = self.run_application(["--publish-positions"], standalone=True)
        self.assertEqual(session.call_args.kwargs["standalone_cores"], 2)
        history.assert_called_once()
        live.assert_called_once()
        spark.streams.awaitAnyTermination.assert_called_once()


if __name__ == "__main__":
    unittest.main()

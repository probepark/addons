import asyncio
import contextlib
import importlib.util
import io
import pathlib
import sys
import types
import unittest

sys.modules.setdefault("paho", types.ModuleType("paho"))
sys.modules.setdefault("paho.mqtt", types.ModuleType("paho.mqtt"))
sys.modules.setdefault("paho.mqtt.client", types.ModuleType("paho.mqtt.client"))

MODULE_PATH = pathlib.Path(__file__).resolve().parents[1] / "ezville.py"
SPEC = importlib.util.spec_from_file_location("ezville", MODULE_PATH)
ezville = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ezville)

# Short plug status packet seen in the field: slot count says 3 plugs, payload only covers fewer.
SHORT_PACKET = "F7391F81030F"


class ShortPlugPacketLogTests(unittest.TestCase):
    def setUp(self):
        ezville._SHORT_PLUG_WARNED.clear()
        self.handler = object.__new__(ezville.DeviceHandler)
        self.handler.discovery_list = ["plug_15_01", "plug_15_02"]
        self.handler.config = {}

        async def noop(*_a, **_k):
            return None

        self.handler.update_state = noop
        self.handler.mqtt_discovery = noop

    def _run_and_capture(self, times):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            for _ in range(times):
                asyncio.run(self.handler.handle_plug(SHORT_PACKET, True))
        return [l for l in buf.getvalue().splitlines() if "상태 바이트 없음" in l]

    def test_repeated_short_packet_warns_once_per_shape(self):
        lines = self._run_and_capture(50)

        self.assertEqual(len(lines), 1)  # only plug_15_02 is past the packet end; warned once, not 50 times
        self.assertIn("plug_15_02", lines[0])
        self.assertIn("[WARNING]", lines[0])

    def test_new_packet_length_warns_again(self):
        self._run_and_capture(3)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            asyncio.run(self.handler.handle_plug(SHORT_PACKET + "00", True))
        self.assertIn("상태 바이트 없음", buf.getvalue())


if __name__ == "__main__":
    unittest.main()

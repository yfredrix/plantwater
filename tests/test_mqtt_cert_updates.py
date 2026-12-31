import builtins
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock


MQTT_PATH = Path(__file__).resolve().parents[1] / "plantsensor" / "mqtt.py"
OLD_CERT, OLD_KEY = b"\x30old-cert", b"\x30old-key"
NEW_CERT, NEW_KEY = b"\x30new-cert", b"\x30new-key"
PAYLOAD = len(NEW_CERT).to_bytes(2, "big") + NEW_CERT + NEW_KEY


class Reset(BaseException):
    pass


class FakeClient:
    def __init__(self, **kwargs):
        self.params = kwargs

    def set_callback(self, callback):
        self.callback = callback


class CertificateUpdateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cert = Path(self.temp.name) / "cert"
        self.key = Path(self.temp.name) / "key"
        self.config = types.ModuleType("config")
        self.config.ssl_params = {"cert": str(self.cert), "key": str(self.key)}
        self.config.mqtt = {}
        self.robust = types.ModuleType("umqtt.robust")
        self.robust.MQTTClient = FakeClient
        self.modules = {
            "config": self.config,
            "umqtt": types.ModuleType("umqtt"),
            "umqtt.robust": self.robust,
        }
        self.reset_files()

    def reset_files(self):
        for path in Path(self.temp.name).iterdir():
            path.unlink()
        self.cert.write_bytes(OLD_CERT)
        self.key.write_bytes(OLD_KEY)

    def load_mqtt(self):
        spec = importlib.util.spec_from_file_location("test_mqtt", MQTT_PATH)
        module = importlib.util.module_from_spec(spec)
        with mock.patch.dict(sys.modules, self.modules):
            spec.loader.exec_module(module)
        return module

    def assert_pair(self, cert, key):
        self.assertEqual(self.cert.read_bytes(), cert)
        self.assertEqual(self.key.read_bytes(), key)

    def interrupt_after(self, mqtt, limit):
        count = [0]

        def step():
            count[0] += 1
            if count[0] == limit:
                raise Reset()

        def rename(src, dst):
            os.rename(src, dst)
            step()

        def remove(path):
            os.remove(path)
            step()

        class File:
            def __init__(self, file):
                self.file = file

            def __enter__(self):
                return self.file.__enter__()

            def __exit__(self, *args):
                result = self.file.__exit__(*args)
                step()
                return result

        def open_file(path, mode):
            file = builtins.open(path, mode)
            return File(file) if mode == "wb" else file

        mqtt.os = types.SimpleNamespace(stat=os.stat, rename=rename, remove=remove)
        mqtt.open = open_file
        return count

    def test_rejects_empty_certificate(self):
        mqtt = self.load_mqtt()
        self.assertFalse(mqtt._apply_update(b"\x00\x00\x30"))
        self.assert_pair(OLD_CERT, OLD_KEY)

    def test_identical_payload_does_not_write_or_reconnect(self):
        mqtt = self.load_mqtt()
        payload = len(OLD_CERT).to_bytes(2, "big") + OLD_CERT + OLD_KEY
        mqtt.client.check_msg = lambda: mqtt._on_message(mqtt.UPDATE_TOPIC.encode(), payload)
        mqtt.disconnect = mock.Mock()
        with mock.patch.object(mqtt, "open", create=True, wraps=builtins.open) as open_file:
            mqtt.check_updates()
        self.assertTrue(all(call.args[1] == "rb" for call in open_file.call_args_list))
        mqtt.disconnect.assert_not_called()
        self.assertEqual(sorted(path.name for path in Path(self.temp.name).iterdir()), ["cert", "key"])

    def test_update_and_rollback(self):
        mqtt = self.load_mqtt()
        self.assertTrue(mqtt._apply_update(PAYLOAD))
        self.assert_pair(NEW_CERT, NEW_KEY)
        mqtt._rollback()
        self.assert_pair(OLD_CERT, OLD_KEY)
        self.assertFalse(Path(mqtt.TRANSACTION_PATH).exists())

    def test_update_and_commit(self):
        mqtt = self.load_mqtt()
        self.assertTrue(mqtt._apply_update(PAYLOAD))
        mqtt._commit()
        self.assert_pair(NEW_CERT, NEW_KEY)
        self.assertEqual(sorted(path.name for path in Path(self.temp.name).iterdir()), ["cert", "key"])

    def test_reconnect_success_and_failure(self):
        for success in (True, False):
            with self.subTest(success=success):
                self.reset_files()
                mqtt = self.load_mqtt()
                mqtt.client.check_msg = lambda: mqtt._on_message(mqtt.UPDATE_TOPIC.encode(), PAYLOAD)
                mqtt.disconnect = mock.Mock()
                mqtt.connect = mock.Mock(side_effect=[success, True])
                mqtt.check_updates()
                expected = (NEW_CERT, NEW_KEY) if success else (OLD_CERT, OLD_KEY)
                self.assert_pair(*expected)
                self.assertEqual(mqtt.connect.call_count, 1 if success else 2)
                self.assertFalse(Path(mqtt.TRANSACTION_PATH).exists())

    def test_one_changed_credential_is_not_skipped(self):
        mqtt = self.load_mqtt()
        payload = len(OLD_CERT).to_bytes(2, "big") + OLD_CERT + NEW_KEY
        self.assertTrue(mqtt._apply_update(payload))
        self.assert_pair(OLD_CERT, NEW_KEY)
        mqtt._rollback()
        self.assert_pair(OLD_CERT, OLD_KEY)

    def test_restart_after_each_install_and_commit_step(self):
        for limit in range(1, 20):
            with self.subTest(step=limit):
                self.reset_files()
                mqtt = self.load_mqtt()
                count = self.interrupt_after(mqtt, limit)
                try:
                    mqtt._apply_update(PAYLOAD)
                    mqtt._commit()
                except Reset:
                    pass
                recovered = self.load_mqtt()
                pair = (self.cert.read_bytes(), self.key.read_bytes())
                self.assertIn(pair, ((OLD_CERT, OLD_KEY), (NEW_CERT, NEW_KEY)))
                self.assertEqual(recovered.client.params["ssl_params"], {"cert": pair[0], "key": pair[1]})
                self.assertFalse(Path(recovered.TRANSACTION_PATH).exists())
                if count[0] < limit:
                    break

    def test_restart_after_each_rollback_step(self):
        for limit in range(1, 15):
            with self.subTest(step=limit):
                self.reset_files()
                mqtt = self.load_mqtt()
                self.assertTrue(mqtt._apply_update(PAYLOAD))
                count = self.interrupt_after(mqtt, limit)
                try:
                    mqtt._rollback()
                except Reset:
                    pass
                self.load_mqtt()
                self.assert_pair(OLD_CERT, OLD_KEY)
                self.assertFalse(Path(mqtt.TRANSACTION_PATH).exists())
                if count[0] < limit:
                    break


if __name__ == "__main__":
    unittest.main()

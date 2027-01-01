"""Cloud mode, against a TLS stand-in for Flame Boss's servers (user T-42 / token "tok").

localhost plays myflameboss.com and s2.localhost (127.0.0.2) plays a second server.
"""
import asyncio
import json
import socket
import ssl
import time

import paho.mqtt.client as mqtt
import pytest
import pytest_socket
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.util.unit_system import METRIC_SYSTEM

from custom_components.flameboss import cloud

from .test_integration import DUMP, _wait

DEV = 424242
CA = "/tmp/broker/c.pem"
PORT = 18883
FORM = {"username": "T-42", "token": "tok"}


class FakeServer:
    """One Flame Boss server: answers the announcement and relays a controller."""

    def __init__(self, ip, directory=(), dev=None):
        self.received, self.announced, self.dev, self.directory = [], 0, dev, directory
        self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.c.username_pw_set("T-42", "tok")
        ctx = ssl.create_default_context(cafile=CA)
        ctx.check_hostname = False
        self.c.tls_set_context(ctx)
        self.c.on_message = self._msg
        self.c.connect(ip, PORT)
        self.c.subscribe([("user/42/send", 1), ("flameboss/+/recv", 1)])
        self.c.loop_start()

    def _msg(self, c, u, m):
        msg = json.loads(m.payload)
        if m.topic == "user/42/send":
            self.announced += 1
            self.announce()
            return
        self.received.append((m.topic, msg))
        if msg["name"] == "sync":
            self.dump()

    def announce(self):
        for d in self.directory:
            self.c.publish("user/42/recv", json.dumps({"name": "connected", **d}), 1)

    def dump(self):
        for up in DUMP:
            self.c.publish(f"flameboss/{self.dev}/send/{'open' if up['name'] == 'temps' else 'data'}", json.dumps(up), 1)

    def close(self):
        self.c.disconnect()
        self.c.loop_stop()


@pytest.fixture(autouse=True)
def fake_cloud(monkeypatch, socket_enabled):
    pytest_socket.socket_allow_hosts(["127.0.0.1", "127.0.0.2"])
    real = socket.getaddrinfo
    ips = {"s2.localhost": "127.0.0.2", "localhost": "127.0.0.1"}
    monkeypatch.setattr(socket, "getaddrinfo", lambda h, *a, **k: real(ips.get(h, h), *a, **k))
    monkeypatch.setattr(cloud, "CLOUD_HOST", "localhost")
    init = cloud.FlameBossCloudClient.__init__

    def patched(self, *a, **k):
        init(self, *a, **{"host": "localhost", "port": PORT, **k})

    monkeypatch.setattr(cloud.FlameBossCloudClient, "__init__", patched)
    ctx = lambda: ssl.create_default_context(cafile=CA)
    monkeypatch.setattr("custom_components.flameboss.get_default_context", ctx)
    monkeypatch.setattr("custom_components.flameboss.config_flow.get_default_context", ctx)
    monkeypatch.setattr("custom_components.flameboss.config_flow.DISCOVERY_SECONDS", 1)


async def _start(hass):
    flow = await hass.config_entries.flow.async_init("flameboss", context={"source": "user"})
    return await hass.config_entries.flow.async_configure(flow["flow_id"], {"next_step_id": "cloud"})


async def _submit(hass, flow, data):
    return await hass.config_entries.flow.async_configure(flow["flow_id"], data)


async def test_form_errors(hass):
    flow = await _start(hass)
    for data, error in (
        ({"username": "me@example.com", "token": "tok"}, "invalid_username"),
        ({"username": "T-42", "token": "nope"}, "invalid_login"),
        (FORM, "no_devices"),
    ):
        result = await _submit(hass, flow, data)
        assert result["type"] is FlowResultType.FORM
        assert result["errors"] == {"base": error}


@pytest.mark.parametrize("server", ["localhost", "s2.localhost"])
async def test_readings_and_commands(hass, server):
    hass.config.units = METRIC_SYSTEM
    entry_server = await hass.async_add_executor_job(
        FakeServer, "127.0.0.1", [{"server": "localhost"}, {"device_id": DEV, "server": server}],
        DEV if server == "localhost" else 0)
    other = await hass.async_add_executor_job(FakeServer, "127.0.0.2", (), DEV)
    home = entry_server if server == "localhost" else other
    try:
        result = await _submit(hass, await _start(hass), FORM)
        assert result["type"] is FlowResultType.CREATE_ENTRY, result
        entry = result["result"]
        assert entry.data == {"user_id": 42, "token": "tok", "device_id": DEV}
        st = lambda e: hass.states.get(e).state
        pit = "sensor.flame_boss_424242_pit_temperature"
        number = "number.flame_boss_424242_target_pit_temperature"
        connected = "binary_sensor.flame_boss_424242_connected"
        assert await _wait(hass, lambda: hass.states.get(pit) and st(pit) == "107.2")
        assert st("sensor.flame_boss_424242_blower") == "25.5"
        assert st(connected) == "on"
        assert st(number) == "176.7"

        await hass.services.async_call("number", "set_value", {"entity_id": number, "value": 120}, blocking=True)
        want = (f"flameboss/{DEV}/recv", {"name": "set_temp", "value": 1200})
        assert await _wait(hass, lambda: want in home.received)
        if server != "localhost":
            assert all(t != want[0] for t, _ in entry_server.received)

        # The controller goes quiet: readings become unavailable and commands are refused.
        client = entry.runtime_data
        client.state.last_message = time.time() - 200
        client._notify()
        await hass.async_block_till_done()
        assert st(pit) == "unavailable"
        assert st(connected) == "off"
        with pytest.raises(Exception):
            await client.async_set_temp(100)

        # It comes back (Flame Boss announces it again).
        await hass.async_add_executor_job(entry_server.announce)
        home.dump()
        assert await _wait(hass, lambda: st(pit) == "107.2")
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
        assert client._client is None and client._data is None
    finally:
        entry_server.close()
        other.close()


async def test_moves_between_servers(hass):
    a = await hass.async_add_executor_job(FakeServer, "127.0.0.1", [{"device_id": DEV, "server": "localhost"}], DEV)
    b = await hass.async_add_executor_job(FakeServer, "127.0.0.2", (), DEV)
    try:
        entry = (await _submit(hass, await _start(hass), FORM))["result"]
        client = entry.runtime_data
        assert await _wait(hass, lambda: client.available)
        a.directory = [{"device_id": DEV, "server": "s2.localhost"}]
        a.announce()
        assert await _wait(hass, lambda: any(m["name"] == "sync" for _, m in b.received))
        await client.async_set_temp(120)
        assert await _wait(hass, lambda: any(m["name"] == "set_temp" for _, m in b.received))
        # A server outside Flame Boss's domain is never contacted.
        a.directory = [{"device_id": DEV, "server": "evil.example"}]
        a.announce()
        await asyncio.sleep(0.5)
        assert client._data_server == "s2.localhost"
        await hass.config_entries.async_unload(entry.entry_id)
    finally:
        a.close()
        b.close()


async def test_rejected_token_asks_for_a_new_one(hass):
    a = await hass.async_add_executor_job(FakeServer, "127.0.0.1", [{"device_id": DEV, "server": "localhost"}], DEV)
    try:
        entry = (await _submit(hass, await _start(hass), FORM))["result"]
        hass.config_entries.async_update_entry(entry, data={**entry.data, "token": "old"})
        flows = lambda: [f for f in hass.config_entries.flow.async_progress() if f["context"]["source"] == "reauth"]
        assert await _wait(hass, lambda: flows())
        result = await _submit(hass, flows()[0], {"username": "T-7", "token": "tok"})
        assert result["errors"] == {"base": "wrong_account"}
        result = await _submit(hass, flows()[0], FORM)
        assert result["type"] is FlowResultType.ABORT and result["reason"] == "reauth_successful"
        assert await _wait(hass, lambda: entry.runtime_data.available)
        await hass.config_entries.async_unload(entry.entry_id)
    finally:
        a.close()

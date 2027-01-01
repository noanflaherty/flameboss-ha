"""Cloud client: the same messages as the local broker, relayed by myflameboss.com.

Per Flame Boss's API docs (https://github.com/flameboss/fb-api-doc) and their own
Home Assistant relay: log in over TLS with username "T-<user id>" and the
account's API token, subscribe to user/<user id>/recv, then publish
{"name":"connected"} on user/<user id>/send. The server answers with one
"connected" message per controller, naming the server that hosts it. Controllers
can move between servers, so we follow those messages.

This module has no Home Assistant imports so it can be tested on its own.
"""

from __future__ import annotations

import asyncio
import logging
import ssl
import threading
import time
import uuid
from typing import Any, Callable

import paho.mqtt.client as mqtt

from .client import FlameBossClient, FlameBossState, _new_mqtt_client, decode_payload, encode_command

_LOGGER = logging.getLogger(__name__)

CLOUD_HOST = "myflameboss.com"
CLOUD_PORT = 8883
# Same limit as Flame Boss's own relay: no message for this long means the
# controller is off, even though the cloud connection is still up.
OFFLINE_AFTER = 180
AUTH_ERRORS = (4, 5, 134, 135)


class FlameBossCloudClient(FlameBossClient):
    """Follows one controller through Flame Boss's cloud."""

    KEEPALIVE = 60
    # A rejected token stays rejected, so don't keep hammering Flame Boss's server.
    AUTH_RETRY = 900

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        user_id: int,
        token: str,
        device_id: int | None = None,
        ssl_context: ssl.SSLContext | None = None,
        host: str = CLOUD_HOST,
        port: int = CLOUD_PORT,
        on_update: Callable[[FlameBossState], None] | None = None,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
        on_auth_failed: Callable[[], None] | None = None,
    ) -> None:
        super().__init__(
            loop, host, port, pin=token, device_id=device_id, username=f"T-{user_id}",
            on_update=on_update, on_event=on_event, on_auth_failed=on_auth_failed,
        )
        self.user_id = user_id
        self.devices: dict[int, str] = {}
        self._ssl = ssl_context
        self._entry_server = host
        # Second connection, used when the controller lives on another server.
        self._data: mqtt.Client | None = None
        self._data_server: str | None = None
        self._lock = threading.Lock()  # guards the two connections (executor threads)

    # ---- lifecycle -------------------------------------------------------

    @property
    def available(self) -> bool:
        last = self.state.last_message
        return self.state.connected and last is not None and time.time() - last < OFFLINE_AFTER

    @property
    def configuration_url(self) -> str:
        return f"https://{CLOUD_HOST}/"

    @property
    def online(self) -> bool:
        return self.available

    async def discover(self, seconds: float) -> dict[int, str]:
        """Wait a moment for the server to list the account's controllers."""
        await asyncio.sleep(seconds)
        return dict(self.devices)

    # ---- paho side (runs in executor / paho thread) ----------------------

    def _new(self, on_connect: Callable, on_disconnect: Callable) -> mqtt.Client:
        client = _new_mqtt_client(f"ha-flameboss-{uuid.uuid4().hex[:8]}")
        client.username_pw_set(self._username, self.pin)
        if self._ssl is not None:
            client.tls_set_context(self._ssl)
        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        client.on_message = self._on_message
        return client

    def _connect(self) -> None:
        self._entry_server = self.host
        client = self._client = self._new(self._on_connect, self._on_disconnect)
        client.connect(self.host, self.port, keepalive=self.KEEPALIVE)
        client.loop_start()

    def _teardown(self) -> None:
        with self._lock:
            self._close_data()
            super()._teardown()

    def _close_data(self) -> None:
        client, self._data, self._data_server = self._data, None, None
        if client is not None:
            client.disconnect()
            client.loop_stop()

    def _on_connect(self, client, userdata, flags, rc, *args) -> None:
        code = getattr(rc, "value", rc)
        if code != 0:
            self.auth_failed = code in AUTH_ERRORS
            self.last_error = f"Flame Boss refused the login (code {code})"
            _LOGGER.warning("%s", self.last_error)
            self._loop.call_soon_threadsafe(self._disconnected.set)
            self._loop.call_soon_threadsafe(self._first_attempt.set)
            return
        self.auth_failed = False
        self.last_error = None
        client.subscribe(f"user/{self.user_id}/recv", qos=1)
        client.publish(f"user/{self.user_id}/send", encode_command({"name": "connected"}), 1)
        self._loop.call_soon_threadsafe(self._set_connected, True)

    def _on_message(self, client, userdata, message) -> None:
        data = decode_payload(message.payload)
        if data is None:
            return
        if message.topic == f"user/{self.user_id}/recv":
            if data.get("name") == "connected":
                self._loop.call_soon_threadsafe(self._on_directory, data)
            return
        parts = message.topic.split("/")
        if len(parts) >= 3 and parts[0] == "flameboss" and parts[1] == str(self.state.device_id):
            self._loop.call_soon_threadsafe(self._handle, data, self.state.device_id)

    def _subscribe_device(self, client: mqtt.Client) -> None:
        # Explicit topics: Flame Boss notes its server may ignore a send/# wildcard.
        for sub in ("open", "data"):
            client.subscribe(f"flameboss/{self.state.device_id}/send/{sub}", qos=1)
        client.publish(f"flameboss/{self.state.device_id}/recv", encode_command({"name": "sync"}), 1)

    # ---- event loop side -------------------------------------------------

    def _allowed(self, server: str) -> bool:
        """Never send the token to a host outside Flame Boss's domain."""
        return server == self.host or server.endswith(f".{self.host}")

    def _on_directory(self, data: dict[str, Any]) -> None:
        server = str(data.get("server") or self.host)
        if not self._allowed(server):
            _LOGGER.warning("Ignoring unexpected Flame Boss server %s", server)
            return
        if data.get("device_id") is None:
            self._entry_server = server
            return
        device = int(data["device_id"])
        self.devices[device] = server
        if device == self.state.device_id:
            self._loop.create_task(self._route(server))

    async def _route(self, server: str) -> None:
        try:
            await self._loop.run_in_executor(None, self._route_sync, server)
        except Exception as err:  # noqa: BLE001
            # Dropping the main connection makes _run() retry from the start.
            _LOGGER.debug("Could not reach Flame Boss server %s: %s", server, err)
            self._disconnected.set()

    def _route_sync(self, server: str) -> None:
        with self._lock:
            # None means the main connection was closed while this was waiting.
            if self._client is not None:
                self._switch(server)

    def _switch(self, server: str) -> None:
        if server in (self._entry_server, self.host):
            self._close_data()
            self._subscribe_device(self._client)
            return
        if self._data is not None and self._data_server == server:
            return
        self._close_data()

        def connected(client, userdata, flags, rc, *args) -> None:
            if getattr(rc, "value", rc) == 0:
                self._subscribe_device(client)
            else:
                _LOGGER.warning("Flame Boss server %s refused the login (%s)", server, rc)

        data = self._new(connected, lambda *args: None)
        data.connect(server, self.port, keepalive=self.KEEPALIVE)
        self._data, self._data_server = data, server
        data.loop_start()

    # ---- commands --------------------------------------------------------

    async def async_send(self, data: dict[str, Any]) -> None:
        if not self.available:
            raise ConnectionError("The controller is offline")
        client = self._data or self._client
        topic = f"flameboss/{self.state.device_id}/recv"
        info = await self._loop.run_in_executor(None, client.publish, topic, encode_command(data), 1)
        if info.rc != 0:
            raise ConnectionError(f"Send failed (code {info.rc})")

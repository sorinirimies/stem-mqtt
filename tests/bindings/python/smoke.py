"""Runtime smoke test for the Python bindings: client + broker, both callback
directions, real sockets. Prints `SMOKE OK` on success (the runner checks it).

Scenario (identical in every language's smoke test):
  1. start a broker on an ephemeral port with an auth provider + event listener
  2. a subscriber connects and subscribes (QoS 1)
  3. a publisher connects and publishes a QoS 1 message
  4. the subscriber's listener receives it (broker -> client callback path)
  5. a client with bad credentials is refused (foreign auth callback path)
  6. the broker's event listener saw the connections (foreign event callback path)
  7. broker stops cleanly
"""

import asyncio
import threading

# The runner stages the generated modules (they use package-relative imports)
# plus the native libraries into the `mqttpkg` package.
from mqttpkg import mqtt_broker, mqtt_client


class Inbox(mqtt_client.MqttMessageListener):
    def __init__(self):
        self.messages = []
        self.event = threading.Event()

    def on_message(self, message):
        self.messages.append(message)
        self.event.set()

    def on_disconnected(self, reason):
        pass


class Auth(mqtt_broker.MqttAuthProvider):
    def authenticate(self, client_id, username, password):
        return username != "bad"


class Events(mqtt_broker.MqttBrokerEventListener):
    def __init__(self):
        self.connected = []

    def on_client_connected(self, client_id):
        self.connected.append(client_id)

    def on_client_disconnected(self, client_id, reason):
        pass

    def on_message_published(self, client_id, topic, qos):
        pass


class AddOneAuth(mqtt_broker.MqttEnhancedAuthProvider):
    """MQTT 5 enhanced auth: challenge with [7]; the response must be [8]."""

    def __init__(self):
        self.initial_data = []

    def step(self, client_id, method, data, round):
        if round == 0:
            if client_id == "py-eauth-exchange":
                self.initial_data.append(None if data is None else bytes(data))
            return mqtt_broker.EnhancedAuthStep(
                outcome=mqtt_broker.EnhancedAuthOutcome.CONTINUE, data=b"\x07"
            )
        ok = data is not None and bytes(data) == b"\x08"
        return mqtt_broker.EnhancedAuthStep(
            outcome=mqtt_broker.EnhancedAuthOutcome.SUCCESS
            if ok
            else mqtt_broker.EnhancedAuthOutcome.FAILURE,
            data=b"welcome" if ok else b"",
        )


class AddOneHandler(mqtt_client.MqttAuthHandler):
    def respond(self, method, challenge):
        return bytes(b + 1 for b in challenge)


class AddOneVerifier(mqtt_client.MqttAuthVerifier):
    def verify(self, method, data):
        return method == "X-ADD-ONE" and data is not None and bytes(data) == b"welcome"


class AddOneExchange(mqtt_client.MqttAuthExchange):
    def __init__(self):
        self.calls = 0
        self.challenges = []

    def initial(self, method):
        self.calls += 1
        return mqtt_client.MqttAuthData(data=f"nonce-{self.calls}".encode())

    def respond(self, method, challenge):
        self.challenges.append(None if challenge is None else bytes(challenge))
        if method != "X-ADD-ONE" or challenge is None or bytes(challenge) != b"\x07":
            return None
        return mqtt_client.MqttAuthData(data=b"\x08")

    def verify(self, method, data):
        return method == "X-ADD-ONE" and data is not None and bytes(data) == b"welcome"


class PresenceBroker(mqtt_broker.MqttEnhancedAuthProviderV2):
    def __init__(self):
        self.initials = []
        self.responses = []
        self.attempts = {}

    def step(self, attempt_id, client_id, method, data, round):
        if round == 0:
            assert attempt_id not in self.attempts
            self.attempts[attempt_id] = bytes(data)
            self.initials.append(bytes(data))
            challenge = None if bytes(data) == b"1" else b""
            return mqtt_broker.EnhancedAuthStepV2(
                outcome=mqtt_broker.EnhancedAuthOutcome.CONTINUE, data=challenge
            )
        assert bytes(data) == self.attempts[attempt_id]
        self.responses.append(None if data is None else bytes(data))
        return mqtt_broker.EnhancedAuthStepV2(
            outcome=mqtt_broker.EnhancedAuthOutcome.SUCCESS, data=b""
        )


class ExchangeFactory(mqtt_client.MqttAuthExchangeFactory):
    def __init__(self):
        self.exchanges = []

    def create(self, method):
        assert method == "X-PRESENCE"
        serial = len(self.exchanges) + 1

        class Exchange(mqtt_client.MqttAuthExchange):
            def initial(self, method):
                return mqtt_client.MqttAuthData(data=str(serial).encode())

            def respond(self, method, challenge):
                assert (None if challenge is None else bytes(challenge)) == (None if serial == 1 else b"")
                return mqtt_client.MqttAuthData(data=str(serial).encode())

            def verify(self, method, data):
                return method == "X-PRESENCE" and data is not None and bytes(data) == b""

        exchange = Exchange()
        self.exchanges.append(exchange)
        return exchange


class RejectVerifier(mqtt_client.MqttAuthVerifier):
    def __init__(self):
        self.calls = 0

    def verify(self, method, data):
        self.calls += 1
        return False


def options(port, client_id, username=None):
    return mqtt_client.ConnectOptions(
        host="127.0.0.1",
        port=port,
        client_id=client_id,
        version=mqtt_client.MqttVersion.V5,
        clean_start=True,
        keep_alive_secs=30,
        username=username,
        password=None,
        will=None,
        connect_timeout_secs=10,
        operation_timeout_secs=5,
        auto_reconnect=False,
        reconnect_backoff_secs=0,
        reconnect_max_backoff_secs=0,
        tls=None,
    )


async def check_auth_presence():
    async def read_frame(reader):
        kind = (await reader.readexactly(1))[0]
        length = 0
        for i in range(4):
            value = (await reader.readexactly(1))[0]
            length |= (value & 127) << (7 * i)
            if value & 128 == 0:
                return kind, await reader.readexactly(length)
        raise AssertionError("overlong frame")

    class Echo(mqtt_client.MqttAuthExchange):
        def __init__(self):
            self.seen = []

        def initial(self, method):
            return mqtt_client.MqttAuthData(data=None)

        def respond(self, method, challenge):
            self.seen.append(None if challenge is None else bytes(challenge))
            return mqtt_client.MqttAuthData(data=challenge)

        def verify(self, method, data):
            return method == "X" and data is None

    for challenge in (None, b""):
        finished = asyncio.get_running_loop().create_future()

        async def peer(reader, writer):
            try:
                kind, _ = await read_frame(reader)
                assert kind == 0x10
                props = b"\x15\x00\x01X" + (b"\x16\x00\x00" if challenge is not None else b"")
                auth_body = bytes([0x18, len(props)]) + props
                writer.write(bytes([0xF0, len(auth_body)]) + auth_body)
                await writer.drain()
                kind, response = await read_frame(reader)
                assert kind == 0xF0 and response == auth_body
                writer.write(b"\x20\x07\x00\x00\x04\x15\x00\x01X")
                await writer.drain()
                kind, _ = await read_frame(reader)
                assert kind == 0xE0
                finished.set_result(True)
            except Exception as error:
                finished.set_exception(error)
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(peer, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        opts = options(port, "py-presence")
        opts.auth_method = "X"
        client = mqtt_client.MqttClient(opts)
        exchange = Echo()
        client.set_auth_exchange(exchange)
        try:
            await client.connect()
            await client.disconnect()
            await asyncio.wait_for(finished, 3)
            assert exchange.seen == [challenge]
        finally:
            server.close()
            await server.wait_closed()


async def main():
    # max_packet_size / max_outbound_queue are omitted on purpose: they have
    # record defaults, which proves default-argument support in this binding.
    config = mqtt_broker.MqttBrokerConfig(
        bind_address="127.0.0.1",
        port=0,
        ws_port=None,
        allow_anonymous=True,
        max_clients=0,
        max_qos=mqtt_broker.QoS.EXACTLY_ONCE,
        max_retained_messages=100,
        max_queued_per_client=100,
        redelivery_interval_secs=0,
        tls=None,
    )
    broker = mqtt_broker.MqttBroker(config)
    events = Events()
    broker.set_auth_provider(Auth())
    broker.set_event_listener(events)
    await broker.start()
    assert broker.is_running()
    port = broker.bound_port()
    assert port, "broker must report its bound port"

    inbox = Inbox()
    sub = mqtt_client.MqttClient(options(port, "py-sub"))
    sub.set_message_listener(inbox)
    await sub.connect()
    result = await sub.subscribe("smoke/#", mqtt_client.QoS.AT_LEAST_ONCE)
    assert result.reason_code < 0x80, result

    pub = mqtt_client.MqttClient(options(port, "py-pub"))
    await pub.connect()
    await pub.publish("smoke/py", b"hello-python", mqtt_client.QoS.AT_LEAST_ONCE, False)

    assert await asyncio.to_thread(inbox.event.wait, 5), "no message delivered"
    msg = inbox.messages[0]
    assert msg.topic == "smoke/py" and bytes(msg.payload) == b"hello-python", msg

    refused = False
    try:
        await mqtt_client.MqttClient(options(port, "py-bad", username="bad")).connect()
    except Exception:
        refused = True
    assert refused, "auth provider callback must be able to refuse a client"

    assert {"py-sub", "py-pub"} <= set(events.connected), events.connected

    # Pull-style delivery (the path Dart/Haskell use), alongside callbacks.
    polled = mqtt_client.MqttClient(options(port, "py-polled"))
    polled.enable_message_queue(8)
    await polled.connect()
    await polled.subscribe("smoke/polled", mqtt_client.QoS.AT_LEAST_ONCE)
    await pub.publish("smoke/polled", b"pulled", mqtt_client.QoS.AT_LEAST_ONCE, False)
    pulled = await polled.next_message(5000)
    assert pulled is not None and bytes(pulled.payload) == b"pulled", pulled
    assert await polled.next_message(50) is None, "queue drained"
    await polled.disconnect()

    # MQTT 5 enhanced authentication: challenge/response through foreign
    # callbacks in BOTH directions (broker provider + client handler).
    enhanced_provider = AddOneAuth()
    broker.set_enhanced_auth_provider(enhanced_provider)
    eopts = options(port, "py-eauth")
    eopts.auth_method = "X-ADD-ONE"
    eopts.auth_data = b"hello"
    eclient = mqtt_client.MqttClient(eopts)
    eclient.set_enhanced_auth_callbacks(AddOneHandler(), AddOneVerifier())
    await eclient.connect()
    assert eclient.is_connected()
    await eclient.disconnect()

    rejected_opts = options(port, "py-eauth-bad-final")
    rejected_opts.auth_method = "X-ADD-ONE"
    rejected_opts.auth_data = b"hello"
    rejected_client = mqtt_client.MqttClient(rejected_opts)
    rejected_verifier = RejectVerifier()
    rejected_client.set_enhanced_auth_callbacks(AddOneHandler(), rejected_verifier)
    refused_final = False
    try:
        await rejected_client.connect()
    except Exception:
        refused_final = True
    assert refused_final and rejected_verifier.calls == 1 and not rejected_client.is_connected()

    exchange_options = options(port, "py-eauth-exchange")
    exchange_options.auth_method = "X-ADD-ONE"
    exchange_client = mqtt_client.MqttClient(exchange_options)
    exchange = AddOneExchange()
    exchange_client.set_auth_exchange(exchange)
    for _ in range(2):
        await exchange_client.connect()
        assert exchange_client.is_connected()
        await exchange_client.disconnect()
    assert enhanced_provider.initial_data == [b"nonce-1", b"nonce-2"]
    assert exchange.challenges == [b"\x07", b"\x07"]
    await check_auth_presence()

    presence_provider = PresenceBroker()
    broker.set_enhanced_auth_provider_v2(presence_provider)
    factory = ExchangeFactory()
    isolated_clients = []
    for suffix in ("one", "two"):
        opts = options(port, "py-factory-" + suffix)
        opts.auth_method = "X-PRESENCE"
        client = mqtt_client.MqttClient(opts)
        client.set_auth_exchange_factory(factory)
        isolated_clients.append(client)
    await asyncio.gather(*(client.connect() for client in isolated_clients))
    assert len(factory.exchanges) == 2
    assert sorted(presence_provider.initials) == [b"1", b"2"]
    assert sorted(presence_provider.responses) == [b"1", b"2"]
    await asyncio.gather(*(client.disconnect() for client in isolated_clients))

    await pub.disconnect()
    await sub.disconnect()
    await broker.stop()
    assert not broker.is_running()
    print("SMOKE OK")


asyncio.run(main())

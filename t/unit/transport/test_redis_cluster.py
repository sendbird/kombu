"""
Tests for the redis_cluster transport's connection-error recovery.

Regression cover for an incident where a Celery consumer detached from an
ElastiCache Serverless broker and never reattached, while the process stayed
alive and the pod stayed Ready for 2.5 days.
"""

import socket
from queue import Empty
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip('redis')

from redis.exceptions import (  # noqa: E402
    ClusterDownError,
    ConnectionError,
    MovedError,
    RedisClusterException,
    SlotNotCoveredError,
    TimeoutError,
    TryAgainError,
)

from kombu.transport.redis_cluster import Channel, ClusterPoller  # noqa: E402
from kombu.utils.eventio import _epoll, _select, epoll  # noqa: E402


class _NodesManager:
    def __init__(self, startup_nodes, initialize_raises=False):
        self.startup_nodes = dict(startup_nodes)
        self.initialize_raises = initialize_raises
        self.initialize_calls = 0

    def initialize(self):
        self.initialize_calls += 1
        if self.initialize_raises:
            raise RedisClusterException(
                'Redis Cluster cannot be connected. Please provide at least '
                'one reachable node'
            )
        # redis-py rebuilds startup_nodes from the discovered topology when
        # dynamic_startup_nodes is on, which is how the pop undoes itself.
        self.startup_nodes = {'host:6379': object(), 'host:6380': object()}


def _make_conn(nodes_manager, error):
    """A RedisNodeConnection whose read raises `error`."""
    node = Mock()
    node.name = 'host:6379'

    cluster_connection = Mock()
    cluster_connection.nodes_manager = nodes_manager
    cluster_connection.get_node_from_key.return_value = node

    conn = Mock()
    conn.key = 'host:6379'
    conn.cluster_connection = cluster_connection
    conn.redis_connection.parse_response.side_effect = error
    return conn


class _Channel:
    """
    Minimal stand-in exercising the real parse_response.

    Mock(spec=Channel) cannot be used: `connection` is assigned at runtime, so
    the spec rejects it.
    """

    parse_response = Channel.parse_response
    _recover_from_read_error = Channel._recover_from_read_error
    _brpop_read = Channel._brpop_read

    def __init__(self):
        self.connection = Mock()
        self.ask_errors = {}

    def add_ask_error(self, e, conn):
        self.ask_errors[conn.key] = e


def _make_channel():
    return _Channel()


# ElastiCache Serverless: one hostname, two startup entries, so an endpoint-level
# event takes out every seed at once.
SERVERLESS_SEEDS = {'host:6379': object(), 'host:6380': object()}


@pytest.mark.parametrize('error', [ConnectionError('closed by server'), TimeoutError('read timed out')])
def test_successful_reinitialize_restores_the_popped_node(error):
    """The pop is undone by initialize(); nothing should be lost."""
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, error)
    channel = _make_channel()

    with pytest.raises(type(error)):
        channel.parse_response(conn, 'BRPOP')

    assert nodes_manager.initialize_calls == 1
    assert set(nodes_manager.startup_nodes) == {'host:6379', 'host:6380'}


def test_failed_reinitialize_does_not_shrink_the_seed_list():
    """
    The core regression.

    Before the fix a failed initialize() left the popped node gone, so repeated
    failures drained startup_nodes to empty and the consumer could never
    rediscover the cluster.
    """
    nodes_manager = _NodesManager(SERVERLESS_SEEDS, initialize_raises=True)
    conn = _make_conn(nodes_manager, ConnectionError('closed by server'))
    channel = _make_channel()

    with pytest.raises(ConnectionError):
        channel.parse_response(conn, 'BRPOP')

    assert set(nodes_manager.startup_nodes) == {'host:6379', 'host:6380'}


def test_repeated_failures_never_empty_the_seed_list():
    """Ten consecutive endpoint failures must still leave a node to retry from."""
    nodes_manager = _NodesManager(SERVERLESS_SEEDS, initialize_raises=True)
    channel = _make_channel()

    for _ in range(10):
        conn = _make_conn(nodes_manager, ConnectionError('closed by server'))
        with pytest.raises(ConnectionError):
            channel.parse_response(conn, 'BRPOP')

    assert nodes_manager.startup_nodes, 'startup_nodes drained; consumer can never recover'


def test_failed_reinitialize_still_raises_the_original_error():
    """
    A RedisClusterException from initialize() must not mask the real cause.

    The caller keys its recovery off ConnectionError/TimeoutError; swapping in a
    different exception type hides what actually happened.
    """
    nodes_manager = _NodesManager(SERVERLESS_SEEDS, initialize_raises=True)
    conn = _make_conn(nodes_manager, ConnectionError('closed by server'))
    channel = _make_channel()

    with pytest.raises(ConnectionError, match='closed by server'):
        channel.parse_response(conn, 'BRPOP')


def test_failed_reinitialize_still_unregisters_the_dead_connection():
    """
    Cleanup below the reinitialize must run.

    Previously an exception from initialize() jumped past _unregister, leaving a
    dead socket registered in the poller.
    """
    nodes_manager = _NodesManager(SERVERLESS_SEEDS, initialize_raises=True)
    conn = _make_conn(nodes_manager, ConnectionError('closed by server'))
    channel = _make_channel()

    with pytest.raises(ConnectionError):
        channel.parse_response(conn, 'BRPOP')

    channel.connection.cycle._unregister.assert_called_once_with(channel, conn, 'BRPOP')


def test_successful_read_is_returned_untouched():
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, None)
    conn.redis_connection.parse_response.side_effect = None
    conn.redis_connection.parse_response.return_value = [b'queue', b'{}']
    channel = _make_channel()

    assert channel.parse_response(conn, 'BRPOP') == [b'queue', b'{}']
    assert nodes_manager.initialize_calls == 0


# A `close()`-time BRPOP drain that times out, or hits a connection error,
# on an idle queue is expected, not a failure: `close()` swallows it via
# `except Empty`. Logging it at ERROR (logger.exception) turns every idle
# worker shutdown into a Sentry event. `is_close=True` must downgrade both
# cases to DEBUG while every other call site keeps logging at ERROR.


def test_close_time_timeout_is_not_logged_as_error(monkeypatch):
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, TimeoutError('Timeout reading from socket'))
    channel = _make_channel()

    mock_logger = Mock()
    monkeypatch.setattr('kombu.transport.redis_cluster.logger', mock_logger)

    with pytest.raises(TimeoutError):
        channel.parse_response(conn, 'BRPOP', is_close=True)

    mock_logger.exception.assert_not_called()
    mock_logger.debug.assert_called_once()


def test_close_time_connection_error_is_not_logged_as_error(monkeypatch):
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, ConnectionError('closed by server'))
    channel = _make_channel()

    mock_logger = Mock()
    monkeypatch.setattr('kombu.transport.redis_cluster.logger', mock_logger)

    with pytest.raises(ConnectionError):
        channel.parse_response(conn, 'BRPOP', is_close=True)

    mock_logger.exception.assert_not_called()
    mock_logger.debug.assert_called_once()


def test_non_close_connection_error_is_still_logged_as_error(monkeypatch):
    """Normal-operation ConnectionErrors (is_close unset) keep logging at
    ERROR -- only the close()-drain path is special-cased."""
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, ConnectionError('closed by server'))
    channel = _make_channel()

    mock_logger = Mock()
    monkeypatch.setattr('kombu.transport.redis_cluster.logger', mock_logger)

    with pytest.raises(ConnectionError):
        channel.parse_response(conn, 'BRPOP')

    mock_logger.exception.assert_called_once()
    mock_logger.debug.assert_not_called()


def test_non_close_timeout_is_still_logged_as_error(monkeypatch):
    """Normal-operation BRPOP timeouts (is_close unset) keep logging at
    ERROR -- only the close()-drain path is special-cased."""
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, TimeoutError('Timeout reading from socket'))
    channel = _make_channel()

    mock_logger = Mock()
    monkeypatch.setattr('kombu.transport.redis_cluster.logger', mock_logger)

    with pytest.raises(TimeoutError):
        channel.parse_response(conn, 'BRPOP')

    mock_logger.exception.assert_called_once()
    mock_logger.debug.assert_not_called()


def test_close_calls_brpop_read_with_is_close(monkeypatch):
    """
    Wiring check for the actual regression path: `close()` -> `_brpop_read`
    -> `parse_response` must carry `is_close=True` end to end, not just when
    `parse_response` is called directly.
    """
    nodes_manager = _NodesManager(SERVERLESS_SEEDS)
    conn = _make_conn(nodes_manager, TimeoutError('Timeout reading from socket'))
    channel = _make_channel()

    mock_logger = Mock()
    monkeypatch.setattr('kombu.transport.redis_cluster.logger', mock_logger)

    with pytest.raises(Empty):
        channel._brpop_read(conn=conn, is_close=True)

    mock_logger.exception.assert_not_called()
    mock_logger.debug.assert_called_once()
    assert conn.in_poll is False


# --- Poller bookkeeping (WA-11964, ported from sendbird/kombu#30) ----------
#
# These drive a real ClusterPoller over socketpairs so a stale registration
# shows up as a missing poll event, not just a dict entry.


@pytest.fixture(params=[_select] + ([_epoll] if epoll else []))
def consumer(request):
    cycle = ClusterPoller()
    cycle.poller.close()
    cycle.poller = request.param()
    sockets = []
    clients = []

    def make_client():
        sock, peer = socket.socketpair()
        sockets.extend((sock, peer))
        client = Mock()
        client.connection._sock = sock
        client.connection.disconnect.side_effect = sock.close
        client.peer = peer
        clients.append(client)
        return client

    cluster = Mock()
    cluster.get_node_from_key.return_value = SimpleNamespace(name='node-a')
    cluster.nodes_manager.startup_nodes = {'node-a': object()}
    cluster.get_redis_connection.return_value.client.side_effect = make_client
    channel = object.__new__(Channel)
    channel.connection = SimpleNamespace(
        cycle=cycle, client=SimpleNamespace(transport_options={}),
        _deliver=Mock(),
    )
    channel.__dict__['consumer_clients'] = [cluster]
    channel._active_queues = {'queue'}
    channel.active_fanout_queues = set()
    channel._queue_cycle = Mock()
    channel._queue_cycle.consume.return_value = ['queue']
    channel.ask_errors = {}
    channel._qos = Mock()
    channel.handlers = {'BRPOP': channel._brpop_read}
    cycle._register_BRPOP(channel)
    conn = next(iter(cycle._chan_to_sock))[1]
    yield SimpleNamespace(cycle=cycle, channel=channel, conn=conn,
                          cluster=cluster, clients=clients, sockets=sockets)
    cycle.close()
    cycle.poller.close()
    for sock in sockets:
        sock.close()


@pytest.mark.parametrize('refresh_fails', [False, True])
def test_read_failure_recovers_and_delivers(consumer, refresh_fails, caplog):
    c = consumer
    c.clients[0].connection.disconnect()
    c.clients[0].parse_response.side_effect = TimeoutError('read timeout')
    if refresh_fails:
        c.cluster.nodes_manager.initialize.side_effect = RedisClusterException(
            'topology unavailable')
    with pytest.raises(Empty):
        c.channel._brpop_read(conn=c.conn)
    assert not c.cycle._chan_to_sock
    assert not c.cycle._fd_to_chan
    assert not c.cycle._sock_to_fd
    assert not c.conn.in_poll
    if refresh_fails:
        assert 'topology unavailable' in caplog.text

    c.cluster.nodes_manager.initialize.side_effect = None
    c.cycle._register_BRPOP(c.channel)
    client = c.clients[-1]
    client.connection.send_command.assert_called_once_with('BRPOP', 'queue', 1)
    client.parse_response.return_value = [b'queue', b'{"recovered": true}']
    client.peer.send(b'ready')
    events = c.cycle.poller.poll(0.1)
    assert events
    for fd, event in events:
        c.cycle.handle_event(fd, event)
    c.channel.connection._deliver.assert_called_once_with(
        {'recovered': True}, 'queue')


def test_repeated_cleanup_after_poll_error(consumer):
    c = consumer
    c.clients[0].parse_response.side_effect = TimeoutError('read timeout')
    c.channel._poll_error('BRPOP', c.conn)
    c.cycle._unregister(c.channel, c.conn, 'BRPOP')
    assert not c.cycle._chan_to_sock
    assert not c.cycle._fd_to_chan
    assert not c.cycle._sock_to_fd


@pytest.mark.parametrize('reuse_fd', [False, True])
def test_socket_replacement_rearms_brpop(consumer, reuse_fd):
    c = consumer
    old = c.clients[0].connection._sock
    old_fd = old.fileno()
    if reuse_fd:
        old.close()
    new, peer = socket.socketpair()
    c.sockets.extend((new, peer))
    if reuse_fd:
        assert new.fileno() == old_fd
    c.clients[0].connection._sock = new
    c.clients[0].connection.disconnect.side_effect = new.close
    c.cycle._register_BRPOP(c.channel)
    assert len(c.clients) == 2
    current = c.clients[-1]
    current.connection.send_command.assert_called_once_with('BRPOP', 'queue', 1)
    assert c.cycle._chan_to_sock[(c.channel, c.conn, 'BRPOP')] is current.connection._sock


def test_cleanup_preserves_reused_fd_owner(consumer):
    c = consumer
    old = c.clients[0].connection._sock
    fd = old.fileno()
    old.close()
    other = (Mock(), Mock(), 'BRPOP')
    c.cycle._fd_to_chan[fd] = other
    c.cycle.poller.close()
    c.cycle.poller = Mock()
    c.cycle._unregister(c.channel, c.conn, 'BRPOP')
    assert c.cycle._fd_to_chan[fd] == other
    c.cycle.poller.unregister.assert_not_called()


@pytest.mark.parametrize('during_read', [False, True])
def test_reconnect_during_send_registers_new_socket(consumer, during_read):
    c = consumer
    client = c.clients[0]

    def reconnect(*args):
        client.connection._sock.close()
        new, peer = socket.socketpair()
        c.sockets.extend((new, peer))
        client.connection._sock = new
        client.connection.disconnect.side_effect = new.close
        client.peer = peer

    if during_read:
        # An empty BRPOP reply ends the read; the next poll cycle re-sends.
        client.parse_response.return_value = None
        c.channel._brpop_read(conn=c.conn)
    else:
        c.conn.in_poll = False
    client.connection.send_command.side_effect = reconnect
    c.cycle._register_BRPOP(c.channel)
    assert c.cycle._client_registered(c.channel, c.conn, 'BRPOP')
    client.connection.send_command.side_effect = None
    client.parse_response.return_value = [b'queue', b'{"reconnected": true}']
    client.peer.send(b'ready')
    events = c.cycle.poller.poll(0.1)
    assert events
    for fd, event in events:
        c.cycle.handle_event(fd, event)
    c.channel.connection._deliver.assert_called_once_with(
        {'reconnected': True}, 'queue')


def test_next_send_failure_does_not_drop_received_message(consumer):
    c = consumer
    client = c.clients[0]
    client.parse_response.return_value = [b'queue', b'{"received": true}']
    assert c.channel._brpop_read(conn=c.conn)
    c.channel.connection._deliver.assert_called_once_with(
        {'received': True}, 'queue')
    assert not c.conn.in_poll

    # The next BRPOP is sent on the next poll cycle; a failure there drops
    # the connection, and the cycle after that starts a fresh one.
    client.connection.send_command.side_effect = TimeoutError('send timeout')
    c.cycle._register_BRPOP(c.channel)
    assert not c.cycle._chan_to_sock
    assert not c.conn.in_poll
    c.cycle._register_BRPOP(c.channel)
    c.clients[-1].connection.send_command.assert_called_once_with(
        'BRPOP', 'queue', 1)


def test_try_again_keeps_connection_and_reissues_brpop(consumer):
    c = consumer
    c.clients[0].parse_response.side_effect = TryAgainError('try again')
    c.channel._brpop_read(conn=c.conn)
    assert c.cycle._client_registered(c.channel, c.conn, 'BRPOP')
    c.cycle._register_BRPOP(c.channel)
    assert len(c.clients) == 1
    assert c.clients[0].connection.send_command.call_count == 2
    c.cluster.nodes_manager.initialize.assert_not_called()


def test_failed_registration_is_cleaned_up(consumer):
    c = consumer
    c.cycle._unregister(c.channel, c.conn, 'BRPOP')
    poller = c.cycle.poller
    c.cycle.poller = Mock()
    c.cycle.poller.register.side_effect = OSError('registration failed')
    c.cycle._register_BRPOP(c.channel)
    assert not c.cycle._chan_to_sock
    assert not c.cycle._fd_to_chan
    assert not c.cycle._sock_to_fd
    c.clients[-1].close.assert_called_once()
    c.clients[-1].connection.send_command.assert_not_called()
    c.cycle.poller = poller


@pytest.mark.parametrize('error', [
    MovedError('123 localhost:7001'), SlotNotCoveredError('missing slot'),
    ClusterDownError('cluster down'),
])
def test_other_topology_refresh_failures_are_cleaned_up(consumer, error):
    c = consumer
    c.cluster.reinitialize_counter = 0
    c.cluster._should_reinitialized.return_value = True
    c.cluster.nodes_manager.initialize.side_effect = RedisClusterException(
        'topology unavailable')
    c.clients[0].parse_response.side_effect = error
    with pytest.raises(Empty):
        c.channel._brpop_read(conn=c.conn)
    assert not c.cycle._chan_to_sock
    assert not c.cycle._fd_to_chan
    assert not c.cycle._sock_to_fd


def test_connections_are_scoped_to_channel(consumer):
    c = consumer
    other = Mock()
    other.active_queues = ['queue']
    other.consumer_clients = [c.cluster]
    assert c.cycle._get_conns_for_channel(other)[0] is not c.conn


# --- Requeue from the in-memory copy -------------------------------------
#
# A consumer that is shutting down pops a message from BRPOP after its
# consumer was cancelled, stores it in the unacked hash and requeues it at
# once ("Requeuing undeliverable message"). restore_by_tag used to read the
# payload back with HGET. Behind a Redis proxy that reads from replicas, that
# read could miss the write from a millisecond earlier, return None, and the
# message was dropped while its indices were still removed.

from kombu.transport.redis_cluster import QoS  # noqa: E402


class _ReplicaLagPipe:
    """A pipeline whose reads miss recent writes, like a lagging replica."""

    def __init__(self, client):
        self.client = client
        self.results = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def hget(self, key, field):
        self.client.hget_calls += 1
        self.results.append(None)
        return self

    def zrem(self, key, member):
        self.client.calls.append(('zrem', key, member))
        self.results.append(1)
        return self

    def hdel(self, key, field):
        self.client.calls.append(('hdel', key, field))
        self.results.append(1 if field in self.client.owned else 0)
        self.client.owned.discard(field)
        return self

    def execute(self):
        results, self.results = self.results, []
        return results


class _ReplicaLagClient:
    def __init__(self, owned):
        self.owned = set(owned)
        self.calls = []
        self.hget_calls = 0

    def pipeline(self):
        return _ReplicaLagPipe(self)


class _QoSChannel:
    unacked_key = 'unacked.{{{queue}}}'
    unacked_index_key = 'unacked_index.{{{queue}}}'
    do_restore = False

    def __init__(self, client):
        self.client = client
        self.restored = []

    def conn_or_acquire(self, client=None):
        from contextlib import nullcontext
        return nullcontext(client or self.client)

    def _do_restore_message(self, payload, exchange, routing_key, client,
                            leftmost=False):
        self.restored.append((payload, exchange, routing_key, leftmost))


def _message(tag, queue='celery0'):
    return SimpleNamespace(
        delivery_tag=tag,
        delivery_info={'exchange': '', 'routing_key': queue},
        _raw={'body': tag, 'headers': {}, 'properties': {}},
    )


def _qos(owned, messages):
    client = _ReplicaLagClient(owned)
    channel = _QoSChannel(client)
    qos = QoS(channel)
    qos._on_collect.cancel()
    for message in messages:
        qos._delivered[message.delivery_tag] = message
    return qos, channel, client


def test_reject_requeues_from_memory_when_replica_lags():
    message = _message('t1')
    qos, channel, client = _qos({'t1'}, [message])

    qos.reject('t1', requeue=True)

    assert channel.restored == [(message._raw, '', 'celery0', True)]
    assert client.hget_calls == 0
    assert ('hdel', 'unacked.{celery0}', 't1') in client.calls


def test_reject_does_not_requeue_a_message_it_no_longer_owns():
    # Another consumer restored it after the visibility timeout (or it was
    # acked): HDEL on the primary returns 0, so it is not pushed twice.
    qos, channel, client = _qos(set(), [_message('t1')])

    qos.reject('t1', requeue=True)

    assert channel.restored == []


def test_reject_without_requeue_only_removes_indices():
    qos, channel, client = _qos({'t1'}, [_message('t1')])

    qos.reject('t1', requeue=False)

    assert channel.restored == []
    assert ('hdel', 'unacked.{celery0}', 't1') in client.calls


def test_restore_unacked_requeues_owned_messages_from_memory():
    m1, m2, m3 = _message('t1'), _message('t2', 'celery3'), _message('t3')
    qos, channel, client = _qos({'t1', 't2'}, [m1, m2, m3])

    qos.restore_unacked()

    assert channel.restored == [
        (m1._raw, '', 'celery0', False),
        (m2._raw, '', 'celery3', False),
    ]
    assert client.hget_calls == 0
    assert not qos._delivered

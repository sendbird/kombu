from contextlib import contextmanager
from time import time, sleep
from queue import Empty
from collections import defaultdict

from kombu.log import get_logger
from kombu.utils.encoding import bytes_to_str
from kombu.utils.eventio import READ, ERR
from kombu.utils.json import loads, dumps
from kombu.utils.objects import cached_property
from kombu.utils.url import parse_url

from . import virtual
from .redis import (
    Channel as RedisChannel,
    MultiChannelPoller,
    MutexHeld,
    QoS as RedisQoS,
    Transport as RedisTransport,
    Mutex
)

try:
    import redis
    from redis.exceptions import MovedError, RedisClusterException, SlotNotCoveredError, AskError, TryAgainError, ClusterDownError, ConnectionError, TimeoutError
except ImportError:
    redis = None

logger = get_logger(__name__)


# Override create_redis_cluster_connection_for_{producer,consumer} to use other redis client
def create_redis_cluster_connection_for_consumer(hostname, port, password, ssl):
    params = {'require_full_coverage': False, 'host': hostname, 'port': port, 'password': password, 'dynamic_startup_nodes': True}
    if ssl:
        params['ssl'] = True

    return redis.RedisCluster(**params)


create_redis_cluster_connection_for_producer = create_redis_cluster_connection_for_consumer


class QoS(RedisQoS):
    def __init__(self, *args, **kwargs):
        super(QoS, self).__init__(*args, **kwargs)
        self._vrestore_count = defaultdict(int)

    def append(self, message, delivery_tag):
        delivery = message.delivery_info
        EX, RK = delivery['exchange'], delivery['routing_key']
        zadd_args = [{delivery_tag: time()}]

        # RK is queue
        unacked_index_key = self.unacked_index_key.format(queue=RK)
        unacked_key = self.unacked_key.format(queue=RK)

        with self.pipe_or_acquire() as pipe:
            pipe.zadd(unacked_index_key, *zadd_args) \
                .hset(unacked_key, delivery_tag,
                      dumps([message._raw, EX, RK])) \
                .execute()
            super(RedisQoS, self).append(message, delivery_tag)

    def restore_unacked(self, client=None):
        with self.channel.conn_or_acquire(client) as client:
            for [tag, message] in self._delivered.items():
                self._restore_delivered(tag, message, client=client)
        self._delivered.clear()

    def ack(self, delivery_tag):
        # Message is not added to _delivered if no_ack is true
        if delivery_tag not in self._delivered:
            super(RedisQoS, self).ack(delivery_tag)
            return
        message = self._delivered[delivery_tag]
        routing_key = message.delivery_info['routing_key']
        self._remove_from_indices(delivery_tag, queue=routing_key).execute()
        super(RedisQoS, self).ack(delivery_tag)

    def reject(self, delivery_tag, requeue=False):
        message = self._delivered[delivery_tag]
        if requeue:
            self._restore_delivered(delivery_tag, message, leftmost=True)
        self.ack(delivery_tag)

    def _restore_delivered(self, delivery_tag, message, client=None,
                           leftmost=False):
        """Requeue a message this consumer holds, from its in-memory copy.

        restore_by_tag reads the payload back from the unacked hash. That
        read can go to a replica (the producer client is often a Redis proxy
        with a replica read policy), and the hash entry may have been written
        only milliseconds earlier: a consumer that is shutting down pops a
        message from BRPOP, append() stores it, and reject() requeues it right
        away. A lagging replica then returns nothing, the indices are removed
        anyway, and the message is gone without a log line.

        This consumer already has the payload, so it is not read back. HDEL
        is a write and runs on the primary; its result tells whether this
        consumer still owns the message. When it is 0, another consumer has
        already restored the message after the visibility timeout (or it was
        acked), so it is not pushed a second time.
        """
        delivery = message.delivery_info
        exchange, routing_key = delivery['exchange'], delivery['routing_key']

        with self.channel.conn_or_acquire(client) as client:
            with client.pipeline() as pipe:
                _, owned = self._remove_from_indices(
                    delivery_tag, pipe, queue=routing_key).execute()
            if owned:
                self.channel._do_restore_message(
                    message._raw, exchange, routing_key, client, leftmost)

    def _remove_from_indices(self, delivery_tag, pipe=None, queue=''):
        assert queue

        unacked_index_key = self.unacked_index_key.format(queue=queue)
        unacked_key = self.unacked_key.format(queue=queue)

        with self.pipe_or_acquire(pipe) as pipe:
            return pipe.zrem(unacked_index_key, delivery_tag) \
                       .hdel(unacked_key, delivery_tag)

    def restore_visible(self, start=0, num=10, interval=100, queue=''):
        assert queue

        self._vrestore_count[queue] += 1
        if (self._vrestore_count[queue] - 1) % interval:
            return
        with self.channel.conn_or_acquire() as client:
            ceil = time() - self.visibility_timeout

            unacked_mutex_key = self.unacked_mutex_key.format(queue=queue)
            unacked_index_key = self.unacked_index_key.format(queue=queue)

            try:
                with Mutex(
                    client,
                    unacked_mutex_key,
                    self.unacked_mutex_expire,
                ):
                    visible = client.zrevrangebyscore(
                        unacked_index_key,
                        ceil,
                        0,
                        start=num and start,
                        num=num,
                        withscores=True
                    )

                    for tag, score in visible or []:
                        self.restore_by_tag(tag, client, queue=queue)
            except MutexHeld:
                pass

    def restore_by_tag(self, tag, client=None, leftmost=False, queue=''):
        assert queue

        unacked_key = self.unacked_key.format(queue=queue)

        with self.channel.conn_or_acquire(client) as client:
            with client.pipeline() as pipe:
                p, _, _ = self._remove_from_indices(
                    tag, pipe.hget(unacked_key, tag), queue=queue).execute()
            if p:
                M, EX, RK = loads(bytes_to_str(p))  # json is unicode
                self.channel._do_restore_message(M, EX, RK, client, leftmost)


class RedisNodeConnection():
    def __init__(self, key, cluster_connection):
        self.cluster_connection = cluster_connection
        self.redis_connection = None
        self.in_poll = False
        self.key = key
        self.timeout = None

class ClusterPoller(MultiChannelPoller):
    def __init__(self):
        super().__init__()
        self._sock_to_fd = {}

    def _register(self, channel, conn, cmd):
        ident = (channel, conn, cmd)

        if ident in self._chan_to_sock:
            self._unregister(*ident)

        if not conn.redis_connection:
            tries = 0
            backoff = [0, 0.1, 0.2, 0.4]
            while True:
                if tries > 3:
                    raise ValueError('Cannot find node for key: {}'.format(conn.key))
                try:
                    if conn.key in channel.ask_errors:
                        ask_error = channel.ask_errors[conn.key]
                        node = conn.cluster_connection.get_node(ask_error.host, ask_error.port)
                    else:
                        node = conn.cluster_connection.get_node_from_key(conn.key)
                    if node:
                        break
                except:
                    logger.exception('Error while getting node from key', extra={"key": conn.key})

                sleep(backoff[tries])
                conn.cluster_connection.nodes_manager.initialize()
                tries += 1

            redis_connection = conn.cluster_connection.get_redis_connection(node)
            conn.redis_connection = redis_connection.client()

        # Make sure the socket exists before it is handed to the poller.
        conn.redis_connection.connection.connect()
        self._register_socket(channel, conn, cmd)

    def _register_socket(self, channel, conn, cmd):
        self._unregister_socket(channel, conn, cmd)
        sock = conn.redis_connection.connection._sock
        self.poller.register(sock, self.eventflags)
        fd = sock.fileno()
        self._fd_to_chan[fd] = (channel, conn, cmd)
        self._chan_to_sock[(channel, conn, cmd)] = sock
        self._sock_to_fd[sock] = fd

    def _client_registered(self, channel, conn, cmd):
        """True only when the poller watches the socket the client uses now."""
        ident = (channel, conn, cmd)
        client = conn.redis_connection
        sock = client.connection._sock if client and client.connection else None
        return (sock is not None and sock.fileno() >= 0 and
                self._chan_to_sock.get(ident) is sock and
                self._sock_to_fd.get(sock) == sock.fileno() and
                self._fd_to_chan.get(sock.fileno()) == ident)

    def _unregister_socket(self, channel, conn, cmd):
        ident = (channel, conn, cmd)
        sock = self._chan_to_sock.pop(ident, None)
        fd = self._sock_to_fd.pop(sock, None)
        # A reused descriptor may already belong to another consumer.
        if fd is not None and self._fd_to_chan.get(fd) == ident:
            self._fd_to_chan.pop(fd, None)
            try:
                self.poller.unregister(fd)
            except (KeyError, ValueError, OSError):
                logger.debug('Redis socket already unregistered', exc_info=True)

    def _unregister(self, channel, conn, cmd):
        # Safe to call twice: parse_response and _poll_error both unregister
        # after a read error on the same connection.
        self._unregister_socket(channel, conn, cmd)
        client, conn.redis_connection = conn.redis_connection, None
        conn.in_poll = False
        if client:
            try:
                # There might be pending BRPOP response on the connection, so we disconnect to ensure safety
                if client.connection:
                    client.connection.disconnect()
            finally:
                client.close()

    def discard(self, channel):
        super().discard(channel)

        # Channel is being removed, unregister all connection belong to channel
        conns_to_unregister = [conn for conn in self._chan_to_sock if conn[0] == channel]
        for conn in conns_to_unregister:
            self._unregister(*conn)

    def _register_BRPOP(self, channel):
        conns = self._get_conns_for_channel(channel)

        for conn in conns:
            ident = (channel, conn, 'BRPOP')

            if not self._client_registered(*ident):
                try:
                    self._register(*ident)
                except:
                    logger.exception('Error while registering BRPOP', extra={"key": conn.key})
                    self._unregister(*ident)

        timeout = channel.connection.client.transport_options.get('brpop_timeout', 1)
        channel._brpop_start(timeout)

    def on_poll_init(self, poller):
        self.poller = poller
        for channel in self._channels:
            for queue in channel.active_queues:
                return channel.qos.restore_visible(
                    num=channel.unacked_restore_limit,
                    queue=queue,
                )

    def maybe_restore_messages(self):
        for channel in self._channels:
            for queue in channel.active_queues:
                return channel.qos.restore_visible(
                    num=channel.unacked_restore_limit,
                    queue=queue,
                )

    def _get_conns_for_channel(self, channel):
        result = []
        conns = [conn for owner, conn, _ in self._chan_to_sock
                 if owner is channel]
        for key in channel.active_queues:
            for client in channel.consumer_clients:
                try:
                    conn = next(x for x in conns if x.key == key and x.cluster_connection == client)
                    conns.remove(conn)
                except StopIteration:
                    conn = RedisNodeConnection(key, client)
                result.append(conn)

        return result

    def handle_event(self, fileno, event):
        if event & READ:
            return self.on_readable(fileno)
        elif event & ERR:
            chan, conn, cmd = self._fd_to_chan[fileno]
            chan._poll_error(cmd, conn)

    def on_readable(self, fileno):
        try:
            chan, conn, cmd = self._fd_to_chan[fileno]
        except KeyError:
            self.poller.unregister(fileno)
            return

        if chan.qos.can_consume():
            return chan.handlers[cmd](**{'conn': conn})


class RedisClusterConnection():
    producer_connections = {}
    consumer_connections = {}
    connection_to_key = {}
    refcounts = {}

    @classmethod
    def get_consumer_connection(cls, host, port, password, ssl):
        key = (host, port, password, ssl, 'consumer')
        if key not in cls.consumer_connections:
            connection = create_redis_cluster_connection_for_consumer(host, port, password, ssl)
            cls.consumer_connections[key] = connection
            cls.connection_to_key[connection] = key
            cls.refcounts[key] = 0

        cls.refcounts[key] += 1

        return cls.consumer_connections[key]

    @classmethod
    def get_producer_connection(cls, host, port, password, ssl):
        key = (host, port, password, ssl, 'producer')
        if key not in cls.producer_connections:
            connection = create_redis_cluster_connection_for_producer(host, port, password, ssl)
            cls.producer_connections[key] = connection
            cls.connection_to_key[connection] = key
            cls.refcounts[key] = 0

        cls.refcounts[key] += 1

        return cls.producer_connections[key]

    @classmethod
    def close(cls, connection):
        key = cls.connection_to_key[connection]

        cls.refcounts[key] -= 1
        if cls.refcounts[key] == 0:
            connection.close()
            del cls.refcounts[key]
            del cls.connection_to_key[connection]
            if key[4] == 'producer':
                del cls.producer_connections[key]
            elif key[4] == 'consumer':
                del cls.consumer_connections[key]
            else:
                raise ValueError(f'Unknown connection type: {key[4]}')


class Channel(RedisChannel):

    QoS = QoS
    socket_keepalive = True

    unacked_key = '_kombu.unacked.{{{queue}}}'
    unacked_index_key = '_kombu.unacked_index.{{{queue}}}'
    unacked_mutex_key = '_kombu.unacked_mutex.{{{queue}}}'

    min_priority = 0
    max_priority = 0
    priority_steps = [min_priority]

    from_transport_options = RedisChannel.from_transport_options + (
        'namespace',
        'keyprefix_queue',
        'keyprefix_fanout',
        'brpop_timeout'
    )

    def __init__(self, conn, *args, **kwargs):
        super().__init__(conn, *args, **kwargs)

        self.ask_errors = {}
        self.consumer_created = False

    def _restore(self, message, leftmost=False):
        if not self.ack_emulation:
            return super(Channel, self)._restore(message)
        tag = message.delivery_tag
        routing_key = message.delivery_info['routing_key']
        unacked_key = self.unacked_key.format(queue=routing_key)

        with self.conn_or_acquire() as client:
            with client.pipeline() as pipe:
                P, _ = pipe.hget(unacked_key, tag) \
                           .hdel(unacked_key, tag) \
                           .execute()
            if P:
                M, EX, RK = loads(bytes_to_str(P))  # json is unicode
                self._do_restore_message(M, EX, RK, client, leftmost)

    @contextmanager
    def conn_or_acquire(self, client=None):
        if client:
            yield client
        else:
            yield self.client

    @cached_property
    def consumer_clients(self):
        self.consumer_created = True

        conninfo = self.connection.client

        parsed = parse_url(conninfo.hostname)
        ssl = parsed['transport'] == 'rediss-cluster'

        connection = RedisClusterConnection.get_consumer_connection(parsed['hostname'], parsed['port'], parsed['password'], ssl)

        # Additional redis cluster
        # redis-cluster://172.16.0.1:7000?alt=redis-cluster://172.16.0.2:7000
        if 'alt' in parsed:
            alt_parsed = parse_url(parsed['alt'])
            alt_ssl = alt_parsed['transport'] == 'rediss-cluster'
            alt_connection = RedisClusterConnection.get_consumer_connection(alt_parsed['hostname'], alt_parsed['port'], alt_parsed['password'], alt_ssl)

            return [connection, alt_connection]

        return [connection]

    @cached_property
    def client(self):
        conninfo = self.connection.client

        parsed = parse_url(conninfo.hostname)
        transport = self.connection.client.transport_cls
        ssl = transport == 'rediss-cluster'

        return RedisClusterConnection.get_producer_connection(parsed['hostname'], parsed['port'], parsed['password'], ssl)

    def close(self):
        already_closed = self.closed

        if self.connection and self.connection.cycle:

            for _, conn, _ in list(self.connection.cycle._chan_to_sock.keys()):
                if not conn.in_poll:
                  continue

                try:
                    self._brpop_read(conn=conn, is_close=True)
                except Empty:
                    pass
                except:
                    logger.exception('Error while closing channel', extra={"key": conn.key})

        super().close()

        if already_closed:
            return

        RedisClusterConnection.close(self.client)
        if self.consumer_created is True:
            for client in self.consumer_clients:
                RedisClusterConnection.close(client)

    def _brpop_start(self, timeout):
        queues = self._queue_cycle.consume(len(self.active_queues))
        if not queues:
            return

        for key in queues:
            for client in self.consumer_clients:
                for owner, conn, _ in list(self.connection.cycle._chan_to_sock):
                    if owner is not self:
                        continue
                    if conn.key == key and conn.in_poll == False and conn.cluster_connection == client:
                        conn.in_poll = True
                        conn.timeout = timeout
                        if conn.key in self.ask_errors:
                            del self.ask_errors[conn.key]
                            try:
                                conn.redis_connection.execute_command('ASKING')
                            except:
                                logger.exception('Error while sending ASKING', extra={"key": conn.key})
                                self.connection.cycle._unregister(self, conn, 'BRPOP')
                                continue

                        self._send_brpop(conn)
                        break

    def _send_brpop(self, conn):
        try:
            conn.redis_connection.connection.send_command('BRPOP', conn.key, conn.timeout)
            # redis-py can reconnect while sending (no socket yet, retry on
            # timeout), which replaces the socket the poller watches. Without
            # re-registering, the reply lands on a socket nobody polls and this
            # queue stays in_poll forever.
            cycle = self.connection.cycle
            if not cycle._client_registered(self, conn, 'BRPOP'):
                cycle._register_socket(self, conn, 'BRPOP')
            conn.in_poll = True
        except Exception:
            logger.exception('Error while sending BRPOP', extra={"key": conn.key})
            self.connection.cycle._unregister(self, conn, 'BRPOP')

    def _brpop_read(self, **options):
        conn = options.pop('conn')
        is_close = options.pop('is_close', False)

        try:
            try:
                resp = self.parse_response(conn, 'BRPOP', is_close=is_close, **options)
            except:
                # We should not throw error on this method to make kombu to continue operation
                raise Empty()

            if resp:
                self.deliver_response(resp)
                return True
        finally:
            conn.in_poll = False

    def _poll_error(self, cmd, conn, **options):
        try:
            resp = self.parse_response(conn, 'BRPOP', **options)
            if resp:
                self.deliver_response(resp)
        except:
            # We should not throw error on this method to make kombu to continue operation
            # Error is logged at `parse_response`
            pass

        self.connection.cycle._unregister(self, conn, 'BRPOP')

    def deliver_response(self, resp):
        dest, item = resp
        dest = bytes_to_str(dest).rsplit(self.sep, 1)[0]
        self._queue_cycle.rotate(dest)
        self.connection._deliver(loads(bytes_to_str(item)), dest)

    def parse_response(self, conn, cmd, **options):
        is_close = options.pop('is_close', False)
        try:
            return conn.redis_connection.parse_response(conn.redis_connection.connection, cmd, **options)
        except Exception as e:
            if is_close and isinstance(e, (TimeoutError, ConnectionError)):
                logger.debug('Timeout/connection error draining pending BRPOP response before close', extra={"key": conn.key})
            else:
                logger.exception('Error while reading from Redis', extra={"key": conn.key})

            if isinstance(e, TryAgainError):
                return  # try again in next BRPOP

            try:
                self._recover_from_read_error(conn, e)
            finally:
                # Always take the failed connection out of the poller, even if
                # topology recovery itself fails.
                self.connection.cycle._unregister(self, conn, cmd)
            raise

    def _recover_from_read_error(self, conn, e):
        try:
            # Mostly copied from https://github.com/sendbird/redis-py/blob/master/redis/cluster.py#L1173
            if isinstance(e, ConnectionError) or isinstance(e, TimeoutError):
                nodes_manager = conn.cluster_connection.nodes_manager
                # Snapshot before popping. With dynamic_startup_nodes a
                # SUCCESSFUL initialize() replaces startup_nodes with the
                # rediscovered topology, so the pop undoes itself. A FAILED one
                # leaves the entry gone for good, and every later failure shrinks
                # the list further until it is empty -- at which point
                # initialize() iterates nothing, can never reach a node again,
                # and this consumer is permanently detached while the process
                # stays alive.
                #
                # That is not hypothetical on a single-endpoint broker: ElastiCache
                # Serverless publishes one hostname as two startup nodes, so a
                # single endpoint-level event fails both at once. It took an
                # insight worker down for 2.5 days.
                seed_nodes = dict(nodes_manager.startup_nodes)
                try:
                    node = conn.cluster_connection.get_node_from_key(conn.key)
                    nodes_manager.startup_nodes.pop(node.name, None)
                except:
                    logger.exception('Error while removing node', extra={"key": conn.key})
                try:
                    nodes_manager.initialize()
                except Exception:
                    # Unguarded, this masks the original error with a
                    # RedisClusterException, so the caller sees the wrong failure.
                    logger.exception('Error while reinitializing cluster nodes', extra={"key": conn.key})
                    # Put the seed list back so the next attempt still has
                    # somewhere to rediscover from.
                    nodes_manager.startup_nodes = seed_nodes
            elif isinstance(e, MovedError):
                conn.cluster_connection.reinitialize_counter += 1
                if conn.cluster_connection._should_reinitialized():
                    conn.cluster_connection.nodes_manager.initialize()
                    conn.cluster_connection.reinitialize_counter = 0
                else:
                    conn.cluster_connection.nodes_manager.update_moved_exception(e)
            elif isinstance(e, SlotNotCoveredError):
                conn.cluster_connection.reinitialize_counter += 1
                if conn.cluster_connection._should_reinitialized():
                    conn.cluster_connection.nodes_manager.initialize()
                    conn.cluster_connection.reinitialize_counter = 0
            elif isinstance(e, AskError):
                self.add_ask_error(e, conn)
            elif isinstance(e, ClusterDownError):
                conn.cluster_connection.nodes_manager.initialize()
        except Exception:
            logger.exception('Error while recovering Redis Cluster topology',
                             extra={"key": conn.key})

    def add_ask_error(self, e, conn):
        self.ask_errors[conn.key] = e


class Transport(RedisTransport):

    Channel = Channel

    driver_type = 'redis-cluster'
    driver_name = driver_type
    can_parse_url = True

    implements = virtual.Transport.implements.extend(
        asynchronous=True, exchange_type=frozenset(['direct'])
    )

    def __init__(self, *args, **kwargs):
        if redis is None:
            raise ImportError('dependency missing: redis')

        super().__init__(*args, **kwargs)
        self.cycle = ClusterPoller()

    def driver_version(self):
        return redis.__version__

    def _get_errors(self):
        connection_errors, channel_errors = super()._get_errors()
        connection_errors += (RedisClusterException, ConnectionError, TimeoutError, MovedError, TryAgainError, ClusterDownError, SlotNotCoveredError, AskError)

        return connection_errors, channel_errors


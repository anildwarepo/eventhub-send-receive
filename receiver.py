"""Receive events from Azure Event Hubs over AMQP (TCP 5671) or HTTPS (AMQP over WebSockets, TLS 443).

Event Hubs has no HTTPS/REST receive API, so "https" uses AMQP over secure
WebSockets on port 443 -- the supported option for firewalls/proxies that only
allow HTTPS traffic.

By default the receiver reads events enqueued after it started, so nothing is
missed while its partition links are still attaching.

Examples:
    python receiver.py --protocol amqp
    python receiver.py --protocol https --from-beginning --max-events 20
    python receiver.py --partition-id 0 --duration 30 --no-debug
"""

import argparse
import json
import threading
import time
from datetime import datetime, timezone

from azure.eventhub import EventHubConsumerClient

import console
from config import PROTOCOLS, amqp_transport, get_credential, load_settings, stop_on_sigterm

RULE_WIDTH = 80


def build_consumer(settings, protocol, consumer_group, http_proxy=None):
    kwargs = {
        "consumer_group": consumer_group,
        "eventhub_name": settings.eventhub_name,
        "transport_type": amqp_transport(protocol),
    }
    if http_proxy:
        kwargs["http_proxy"] = http_proxy
    if settings.uses_sas:
        return EventHubConsumerClient.from_connection_string(settings.connection_string, **kwargs)
    return EventHubConsumerClient(fully_qualified_namespace=settings.namespace, credential=get_credential(), **kwargs)


def _decode(value):
    return value.decode() if isinstance(value, bytes) else value


def format_event(number, partition_id, event, show_debug, receive_protocol):
    raw = event.body_as_str()
    try:
        body = json.dumps(json.loads(raw), indent=2)
    except ValueError:
        body = raw

    props = {_decode(k): _decode(v) for k, v in (event.properties or {}).items()}
    # "sentVia" is stamped by sender.py; "protocol" is the older name for the same property.
    sent_via = props.pop("sentVia", None) or props.pop("protocol", None)
    route = f"sent {sent_via.upper() if sent_via else '?'} -> received {receive_protocol.upper()}"

    received_at = datetime.now(timezone.utc)
    title = f" MESSAGE #{number}  |  partition {partition_id}  |  {route}  |  {received_at:%H:%M:%S} UTC "
    lines = [
        console.demarcation("=" * RULE_WIDTH),
        console.header(title),
        console.demarcation("-" * RULE_WIDTH),
        *(console.message(line) for line in body.splitlines()),
        console.demarcation("=" * RULE_WIDTH),
    ]
    if show_debug:
        enqueued = event.enqueued_time
        enqueued_text = enqueued.strftime("%H:%M:%S.%f")[:-3] if enqueued else "n/a"
        extra = f" props={props}" if props else ""
        lines.append(console.debug(
            f"seq={event.sequence_number} offset={event.offset} enqueued={enqueued_text}{extra}"
        ))
    return "\n".join(lines)


def main():
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--protocol", choices=PROTOCOLS, default=settings.protocol)
    parser.add_argument("--consumer-group", default=settings.consumer_group)
    parser.add_argument("--partition-id", help="read a single partition (default: all)")
    position = parser.add_mutually_exclusive_group()
    position.add_argument("--from-beginning", action="store_true", help="start at the oldest retained event")
    position.add_argument("--latest", action="store_true", help="only events sent after each partition link attaches")
    parser.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = unlimited)")
    parser.add_argument("--duration", type=int, default=0, help="stop after N seconds (0 = run until Ctrl+C)")
    parser.add_argument("--no-debug", action="store_true", help="hide [DEBUG] lines")
    parser.add_argument("--proxy-host", help="HTTP proxy host (https protocol only)")
    parser.add_argument("--proxy-port", type=int, default=8080)
    args = parser.parse_args()

    proxy = None
    if args.proxy_host:
        if args.protocol != "https":
            parser.error("--proxy-host requires --protocol https")
        proxy = {"proxy_hostname": args.proxy_host, "proxy_port": args.proxy_port}

    show_debug = not args.no_debug
    stop_on_sigterm()
    received = 0
    print_lock = threading.Lock()
    stop = threading.Event()

    def emit(text):
        with print_lock:
            print(text, flush=True)

    def on_partition_initialize(partition_context):
        if show_debug:
            emit(console.debug(f"partition {partition_context.partition_id} link attached"))

    def on_event(partition_context, event):
        nonlocal received
        if event is None or stop.is_set():  # None is emitted when max_wait_time elapses with no events
            return
        with print_lock:
            received += 1
            print(format_event(received, partition_context.partition_id, event, show_debug, args.protocol), flush=True)
            if args.max_events and received >= args.max_events:
                stop.set()

    def on_error(partition_context, error):
        pid = partition_context.partition_id if partition_context else "n/a"
        emit(console.error(f"[RECEIVER] partition {pid}: {error!r}"))

    if args.from_beginning:
        starting_position, position_label = "-1", "oldest event"
    elif args.latest:
        starting_position, position_label = "@latest", "latest"
    else:
        starting_position = datetime.now(timezone.utc)
        position_label = f"enqueued after {starting_position:%H:%M:%S} UTC"

    transport = "AMQP over WebSockets (443)" if args.protocol == "https" else "AMQP (5671)"
    emit(console.info(
        f"[RECEIVER] Listening on {settings.namespace}/{settings.eventhub_name} "
        f"[consumer group: {args.consumer_group}] via {transport}. Ctrl+C to stop."
    ))
    if show_debug:
        emit(console.debug(f"starting position: {position_label}"))

    # One client and thread per partition. The SDK's sync processor polls partitions one after another, so each
    # idle partition delays the rest by its socket timeout (0.2s AMQP, 1s WebSockets) and delivery lags badly.
    consumers = {}
    first = None
    try:
        first = build_consumer(settings, args.protocol, args.consumer_group, proxy)
        partition_ids = [args.partition_id] if args.partition_id is not None else first.get_partition_ids()
        consumers[partition_ids[0]] = first
        for pid in partition_ids[1:]:
            consumers[pid] = build_consumer(settings, args.protocol, args.consumer_group, proxy)
    except (Exception, KeyboardInterrupt) as exc:
        for client in set(consumers.values()) | ({first} if first else set()):
            client.close()
        if isinstance(exc, KeyboardInterrupt):
            emit(console.info("[RECEIVER] Stopped. Received 0 event(s)."))
            return
        emit(console.error(f"[RECEIVER] could not connect: {exc}"))
        raise SystemExit(1)
    if show_debug:
        emit(console.debug(f"receiving from {len(partition_ids)} partition(s): {', '.join(partition_ids)}"))

    def receive_partition(pid, client):
        try:
            client.receive(
                on_event=on_event,
                on_error=on_error,
                on_partition_initialize=on_partition_initialize,
                partition_id=pid,
                starting_position=starting_position,
                max_wait_time=5,
            )
        except Exception as exc:  # surface unexpected failures instead of a silent dead thread
            if not stop.is_set():
                emit(console.error(f"[RECEIVER] partition {pid} stopped: {exc!r}"))

    workers = [threading.Thread(target=receive_partition, args=item, daemon=True) for item in consumers.items()]
    for worker in workers:
        worker.start()

    deadline = time.monotonic() + args.duration if args.duration else None
    try:
        # Short waits keep Ctrl+C responsive on Windows.
        while not stop.wait(0.5):
            if deadline and time.monotonic() >= deadline:
                break
    except KeyboardInterrupt:
        pass
    stop.set()

    closers = [threading.Thread(target=client.close, daemon=True) for client in consumers.values()]
    for closer in closers:
        closer.start()
    for thread in closers + workers:
        thread.join(timeout=10)
    emit(console.info(f"[RECEIVER] Stopped. Received {received} event(s)."))


if __name__ == "__main__":
    main()

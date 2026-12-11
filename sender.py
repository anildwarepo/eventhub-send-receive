"""Send events to Azure Event Hubs over AMQP (SDK) or HTTPS (REST API).

Examples:
    python sender.py --protocol amqp --count 10
    python sender.py --protocol https --count 10 --partition-key device-1
    python sender.py --protocol https --partition-id 0 --message "hello"
    python sender.py --protocol amqp --interval 5          # one event every 5s until Ctrl+C
"""

import argparse
import json
import random
import time
from datetime import datetime, timezone

import requests
from azure.eventhub import EventData, EventHubProducerClient

import console
from config import PROTOCOLS, amqp_transport, get_credential, get_https_auth_header, load_settings, stop_on_sigterm

REST_API_VERSION = "2014-01"
REST_MAX_BATCH_BYTES = 900 * 1024  # stay under the 1 MB request limit


def sample_payload(message_id: int, message: str) -> dict:
    return {
        "messageId": message_id,
        "deviceId": "sensor-01",
        "temperature": round(random.uniform(18.0, 28.0), 1),
        "humidity": random.randint(30, 70),
        "message": message,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def build_events(count: int, message: str, first_id: int = 1) -> list[dict]:
    return [sample_payload(first_id + i, message) for i in range(count)]


def create_producer(settings):
    kwargs = {"eventhub_name": settings.eventhub_name, "transport_type": amqp_transport("amqp")}
    if settings.uses_sas:
        return EventHubProducerClient.from_connection_string(settings.connection_string, **kwargs)
    return EventHubProducerClient(fully_qualified_namespace=settings.namespace, credential=get_credential(), **kwargs)


def send_amqp(settings, events, partition_key=None, partition_id=None, producer=None):
    if producer is None:
        with create_producer(settings) as own_producer:
            return send_amqp(settings, events, partition_key, partition_id, own_producer)

    batch_opts = {}
    if partition_id is not None:
        batch_opts["partition_id"] = partition_id
    elif partition_key:
        batch_opts["partition_key"] = partition_key

    sent = 0
    batch = producer.create_batch(**batch_opts)
    for event in events:
        data = EventData(json.dumps(event))
        data.properties = {"sentVia": "amqp"}
        try:
            batch.add(data)
        except ValueError:
            producer.send_batch(batch)
            sent += len(batch)
            batch = producer.create_batch(**batch_opts)
            batch.add(data)
    if len(batch):
        producer.send_batch(batch)
        sent += len(batch)
    return sent


def send_https(settings, events, partition_key=None, partition_id=None, session=None):
    if session is None:
        with requests.Session() as own_session:
            return send_https(settings, events, partition_key, partition_id, own_session)

    base = f"https://{settings.namespace}/{settings.eventhub_name}"
    url = f"{base}/partitions/{partition_id}/messages" if partition_id is not None else f"{base}/messages"
    headers = {
        "Authorization": get_https_auth_header(settings),
        "Content-Type": "application/vnd.microsoft.servicebus.json",
    }
    params = {"timeout": 60, "api-version": REST_API_VERSION}

    def to_rest(event):
        item = {"Body": json.dumps(event), "UserProperties": {"sentVia": "https"}}
        if partition_key and partition_id is None:
            item["BrokerProperties"] = {"PartitionKey": partition_key}
        return item

    sent = 0
    chunk, chunk_bytes = [], 2
    for event in events:
        item = to_rest(event)
        size = len(json.dumps(item)) + 1
        if chunk and chunk_bytes + size > REST_MAX_BATCH_BYTES:
            sent += _post_batch(session, url, headers, params, chunk)
            chunk, chunk_bytes = [], 2
        chunk.append(item)
        chunk_bytes += size
    if chunk:
        sent += _post_batch(session, url, headers, params, chunk)
    return sent


def _post_batch(session, url, headers, params, chunk):
    resp = session.post(url, headers=headers, params=params, data=json.dumps(chunk), timeout=90)
    if resp.status_code != 201:
        raise RuntimeError(f"HTTPS send failed: {resp.status_code} {resp.text}")
    return len(chunk)


def run_interval(settings, args):
    """Send one sample event every `args.interval` seconds until Ctrl+C or `args.count` is reached."""
    target = settings.namespace + "/" + settings.eventhub_name
    print(console.info(f"[SENDER] Sending to {target} via {args.protocol.upper()} every {args.interval}s. Ctrl+C to stop."), flush=True)

    if args.protocol == "https":
        client = requests.Session()
        send = lambda events: send_https(settings, events, args.partition_key, args.partition_id, session=client)
    else:
        client = create_producer(settings)
        send = lambda events: send_amqp(settings, events, args.partition_key, args.partition_id, producer=client)

    sent = failed = 0
    message_id = 1
    try:
        with client:
            while not args.count or sent < args.count:
                started = time.monotonic()
                payload = sample_payload(message_id, args.message)
                try:
                    send([payload])
                    sent += 1
                    elapsed_ms = (time.monotonic() - started) * 1000
                    print(console.info(f"[SENDER] -> sent message #{message_id} via {args.protocol.upper()}"), flush=True)
                    if not args.no_debug:
                        print(console.debug(f"sender: {elapsed_ms:.0f} ms  payload={json.dumps(payload)}"), flush=True)
                except Exception as exc:  # keep the loop alive across transient failures
                    failed += 1
                    print(console.error(f"[SENDER] message #{message_id} failed: {exc}"), flush=True)
                message_id += 1
                time.sleep(max(0.0, args.interval - (time.monotonic() - started)))
    except KeyboardInterrupt:
        pass
    print(console.info(f"[SENDER] Stopped. Sent {sent} message(s), {failed} failed."), flush=True)


def main():
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--protocol", choices=PROTOCOLS, default=settings.protocol)
    parser.add_argument("--count", type=int, help="events to send (default: 5; with --interval: unlimited)")
    parser.add_argument("--interval", type=float, default=0, help="send one event every N seconds until Ctrl+C")
    parser.add_argument("--message", default="hello from python sender")
    parser.add_argument("--no-debug", action="store_true", help="hide [DEBUG] lines in --interval mode")
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--partition-key", help="route events by partition key")
    target.add_argument("--partition-id", help="send directly to a partition, e.g. 0")
    args = parser.parse_args()

    if args.interval < 0:
        parser.error("--interval must be >= 0")
    if args.interval:
        args.count = args.count or 0
        stop_on_sigterm()
        run_interval(settings, args)
        return

    events = build_events(5 if args.count is None else args.count, args.message)
    sender = send_https if args.protocol == "https" else send_amqp
    sent = sender(settings, events, args.partition_key, args.partition_id)
    print(f"Sent {sent} event(s) to {settings.namespace}/{settings.eventhub_name} via {args.protocol.upper()}")


if __name__ == "__main__":
    main()

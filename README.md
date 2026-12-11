# Event Hubs sender / receiver (AMQP + HTTPS)

Python sender and receiver for the `anildwaeventhubns` namespace, hub `eh4`.

| Script | `--protocol amqp` | `--protocol https` |
|---|---|---|
| `sender.py` | AMQP over TCP 5671 (`azure-eventhub` SDK) | Event Hubs REST API (`POST .../messages`) on 443 |
| `receiver.py` | AMQP over TCP 5671 | AMQP over secure WebSockets on 443 |

Event Hubs has no HTTPS/REST **receive** API. For receiving, `https` uses AMQP over WebSockets (TLS on port 443), which is the supported way to consume through firewalls and proxies that only allow HTTPS.

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.sample .env   # then edit .env with your namespace and event hub
az login
```

Settings live in `.env`, which is git-ignored. `.env.sample` is the template and documents every setting. Local (SAS) auth is disabled on the namespace, so authentication uses Microsoft Entra ID through `DefaultAzureCredential`. This can be `az login`, a managed identity, or a service principal set with `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`. The identity needs the **Azure Event Hubs Data Sender** role to send and **Data Receiver** to receive. If SAS auth is enabled on the namespace, you can set `EVENTHUB_CONNECTION_STRING` instead.

The namespace firewall must allow your client IP (or run the scripts from inside the VNet or through a private endpoint).

## Run both together

`run.sh` starts the receiver and a sender that publishes a small JSON payload every 5 seconds. The receiver prints each message in a colour-coded block: cyan separators, a yellow header, a green body and grey `[DEBUG]` lines. Use Git Bash on Windows, or bash on Linux/macOS. If `.venv` is missing, the script creates it and installs the requirements.

```bash
./run.sh                      # protocols from .env, every 5s
./run.sh -s https -r amqp     # send over HTTPS REST, receive over AMQP
./run.sh -s amqp -r https -i 2 -q   # receive over WebSockets, every 2s, no debug lines
```

By default every message uses partition key `sensor-01`, so they land in one partition and print in order. Pass `-k ""` to spread them round-robin across partitions; they can then arrive out of order. Press Ctrl+C to stop both processes. Set `NO_COLOR=1` to turn colours off.

On Windows, use `run.ps1`. It opens the receiver and the sender in **two separate titled PowerShell windows**; press Ctrl+C in each window to stop it. The windows stay open afterwards so you can read the output. It takes the same options as named parameters, plus `-Duration` to stop both after N seconds:

```powershell
.\run.ps1
.\run.ps1 -SendProtocol https -ReceiveProtocol amqp
.\run.ps1 -SendProtocol amqp -ReceiveProtocol https -Interval 2 -Quiet -Duration 60
Get-Help .\run.ps1 -Detailed
```

If scripts are blocked, run `powershell -ExecutionPolicy Bypass -File .\run.ps1`. Startup takes a few seconds while the Azure CLI signs in.

## Usage

```powershell
# Receiver (by default reads events enqueued after it starts; use --latest for @latest)
python receiver.py --protocol amqp
python receiver.py --protocol https --from-beginning --max-events 20
python receiver.py --partition-id 0 --duration 60 --consumer-group cg1 --no-debug
python receiver.py --protocol https --proxy-host myproxy --proxy-port 8080

# Sender
python sender.py --protocol amqp --count 10
python sender.py --protocol https --count 10 --partition-key device-1
python sender.py --protocol https --partition-id 0 --message "hello"
python sender.py --protocol amqp --interval 5            # one event every 5s until Ctrl+C
```

Run `python sender.py -h` or `python receiver.py -h` for all options. The default protocol comes from `EVENTHUB_PROTOCOL` in `.env`.

> The receiver keeps its position in memory only. For production, add a checkpoint store (for example, `azure-eventhub-checkpointstoreblob`) so a restart resumes from the last processed event.

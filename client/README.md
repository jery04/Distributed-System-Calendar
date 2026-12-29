# 🔌 Python Offline Client

The `client/` package provides a durable local outbox for calendar commands.
It lets an integrating Python client preserve work through network
interruptions and reconcile its local projection with the server's incremental
sync API.

## ⚙️ Responsibilities

- Persist signed command envelopes in a local SQLite database.
- Retry a pending command with its original `msg_id`, allowing the server FSM
  to deduplicate an operation that was committed before a response was lost.
- Keep conflicts available for reconciliation instead of silently discarding
  them. A `409` caused by an obsolete event sequence requires a newly
  sequenced command.
- Apply a synchronization page and its next cursor atomically. Store the
  server-authorized projection so revoked or filtered events are removed from
  the local view.
- Supply the Bearer token at send time; do not persist the credential in the
  outbox database.

## 📂 Layout

```text
client/
|-- outbox.py   SQLite-backed command queue and sync reconciliation
`-- README.md   Client contract and usage notes
```

## 🔌 Usage

The caller supplies transport and authentication. The client library does not
open a network connection or manage a login session on its own.

```python
from client.outbox import Outbox

outbox = Outbox("calendar.db")
outbox.enqueue(command_envelope)
sent = outbox.send_pending(
    lambda command: send_to_api(command, bearer_token=token)
)
```

After fetching an incremental sync page, persist its entries, cursor, and
snapshot together:

```python
page = fetch_sync_page(since=outbox.cursor(), bearer_token=token)
outbox.reconcile(
    page["entries"],
    next_cursor=page["next"],
    snapshot=page["snapshot"],
)
```

Transport failures leave commands pending. Permanent rejections and conflicts
remain distinguishable from commands that have been sent. The encrypted
outbox requires its local encryption key to remain available with the
database; losing either makes unsynchronized local work unrecoverable.

For the browser application's separate local queue and interactive workflows,
see the [UI guide](../docs/UI_GUIDE.md). The server-side protocol and
deduplication model are described in the
[distributed-system architecture](../docs/ARCHITECTURE_REPORT.md).

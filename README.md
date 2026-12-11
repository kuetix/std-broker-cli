# std-broker-cli

`kqm`, the command-line client for a kqm broker (and, for the AMQP commands, any AMQP 1.0 broker). Every command is a
small WSL workflow (`workflows/cli/*.wsl`, embedded) over [std-amqp](../amqp) and the broker's REST API;
`cmd/kqm` only parses flags and prints.

The `kqm` binary is built by the application: `make cli` in `kqm/` (its `cmd/cli` calls `brokercli.Main`).

```
export AMQP_USER=app AMQP_PASSWORD=...        # AMQP_URL defaults to amqp://127.0.0.1:5672
kqm ping
kqm send queue://orders '{"id":7}' --subject new -H env=dev
echo body | kqm send queue://orders -
kqm receive queue://orders --count 3 --timeout 2000
kqm tail topic://prices --durable me          # until Ctrl-C
kqm --json receive queue://orders             # whole message, headers included

export KQM_ADMIN_USER=admin KQM_ADMIN_PASSWORD=...   # peek and stats use REST and need an admin
kqm peek orders --max 5                       # next 5 to be delivered; consumes and counts nothing
kqm stats --filter orders                     # totals + one row per destination, busiest first
```

`peek` and `stats` are workflows too (`workflows/cli/peek.wsl`, `stats.wsl`): log in over REST, read, log out (the
session is closed even when the read fails). They go through the one REST leaf `kqm/rest.Call`.
REST base: `--rest` or `KQM_REST_URL`, default `http://127.0.0.1:8161`.

Exit codes: 0 ok, 1 failed, 2 usage, 3 nothing arrived in time. Each message uses its own short
connection (open, take one, close), so `tail` is for watching and debugging, not for throughput.

## The same with `kue`

`kue` has std-amqp compiled in, so the two workflows behind `kqm send` and `kqm receive` also run under `kue run`
(from this directory). The connection comes from the environment, so no password is on the command line:

```
export AMQP_URL=amqp://127.0.0.1:5672 AMQP_USER=app AMQP_PASSWORD=...

# producer: kqm send queue://orders '{"id":7}'
kue run workflows/cli/send.wsl address=queue://orders body='{"id":7}'

# consumer, one message: kqm receive queue://orders
kue run workflows/cli/receive.wsl address=queue://orders
```

Differences: `kue run` prints the workflow's final result (JSON), and under it only `address` and `body` reach the
workflow: the options (`--non-persistent`, `--ttl`, `-H`, `--durable`, `--timeout`) and `tail` are `kqm` features, because
`kue run` does not pass its `key=value` arguments to a workflow as one map. A message sent this way uses the AMQP default
(non-persistent). It also takes one message and waits the default 30 seconds. Use `kqm` for anything beyond a quick check.

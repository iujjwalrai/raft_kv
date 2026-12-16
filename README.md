# raft_kv

A key-value store in Go that keeps its data on several servers using the
[Raft](https://raft.github.io/raft.pdf) consensus algorithm, tested by a simulator
that crashes servers and breaks the network in repeatable ways.

**Status:** early development. Nothing is usable yet.

## Development

Needs Go 1.27 and [golangci-lint](https://golangci-lint.run) v2.

```sh
make test       # run the tests
make test-race  # run them with the race detector
make lint       # run golangci-lint
```

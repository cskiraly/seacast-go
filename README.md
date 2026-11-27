# seacast-go

The core of SEACAST in Go.

SEACAST (Segmented, Encoded, Availability-sampled broadCAST) is a protocol for getting Ethereum's objects to many
nodes fast, from an execution payload to a single vote. The source of an object cuts it into chunks, as few as one for
a small object, and commits to them in the object's id, so that a node can check each chunk on its own; it can also
compress the object and add coded chunks. A node that forwards passes a chunk on once it has checked it, without
waiting for the whole object: it pushes the chunk to some of its peers and announces it to others. A node asks its
peers for the chunks it misses. The same protocol serves broadcast, where every node needs the whole object, and
sampled diffusion, where a node needs only its columns, rows or cells.

The protocol is specified in [seacast-spec](https://github.com/cskiraly/seacast-spec), and this code follows its
`seacast.md` at v0.12.0. The package `seacast` holds the protocol's messages, its object types' parameters and the
node that runs its rules. It names no transport. A binding carries the messages on a wire and calls the core. The
gossipsub binding lives in a fork of go-libp2p-pubsub that imports this package.

## Use

```
go get github.com/cskiraly/seacast-go
```

```go
import "github.com/cskiraly/seacast-go"
```

The package needs Go 1.26. Outside the standard library it imports only `github.com/golang/snappy`, and its tests
also import `github.com/multiformats/go-varint`.

## Status

This is research code. Until v1.0.0, any release may change the API.

## License

The library is licensed under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.html)
or any later version (`COPYING.LESSER`), which builds on the GNU General Public License v3.0 (`COPYING`).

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

## Read more

- [SEACAST: fast, lean, sampled broadcast for Ethereum, with an executable spec and a formal
  model](https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167),
  the post on ethresear.ch that introduced SEACAST (2026-10-21).
- [The same text, kept current](https://notes.ethereum.org/@cskiraly/seacast), with the results added since.
- [The specification](https://github.com/cskiraly/seacast-spec), with the simulator that runs it and its formal
  models.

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

## Cite as

To cite SEACAST, cite the post that introduced it:

Csaba Kiraly. “SEACAST: fast, lean, sampled broadcast for Ethereum, with an executable spec and a formal model.”
ethresear.ch, 2026-10-21.
https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167

```bibtex
@misc{kiraly2026seacast,
  author       = {Csaba Kiraly},
  title        = {{SEACAST}: fast, lean, sampled broadcast for {Ethereum}, with an executable spec and a formal model},
  year         = {2026},
  month        = oct,
  howpublished = {\url{https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167}}
}
```

To cite this code, give its version:

Csaba Kiraly. “seacast-go: the core of SEACAST in Go.” v0.1.0, 2026-11-27. https://github.com/cskiraly/seacast-go

```bibtex
@software{kiraly2026seacastgo,
  author  = {Csaba Kiraly},
  title   = {seacast-go: the core of {SEACAST} in Go},
  version = {0.1.0},
  year    = {2026},
  month   = nov,
  url     = {https://github.com/cskiraly/seacast-go}
}
```

`CITATION.cff` holds both in the Citation File Format, with the post as the preferred citation.

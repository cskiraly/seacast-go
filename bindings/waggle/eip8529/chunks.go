// Package eip8529 is EIP-8529's aggregate as an object type of bindings/waggle, in the binding's
// EIP-8529 format (WireEIP8529): the chunking of a proof and its commitment, the SSZ forms of the
// messages' fields, and the checks of what arrives.
package eip8529

import "crypto/sha256"

const (
	// TotalChunks is TOTAL_PROOF_CHUNKS.
	TotalChunks = 64
	// Depth is PROOF_CHUNK_INCLUSION_PROOF_DEPTH.
	Depth = 6
	// MaxProofSize is MAX_STARK_PROOF_SIZE.
	MaxProofSize = 1 << 20
	// MaxChunkSize is MAX_PROOF_CHUNK_SIZE.
	MaxChunkSize = MaxProofSize / TotalChunks
)

// Root is an SSZ root, and a node of a proof's chunk tree.
type Root [32]byte

// Branch is a chunk's chunk_inclusion_proof: the siblings on its leaf's path to the root, the leaf's
// own sibling first.
type Branch [Depth]Root

// ChunkLen is the length compute_proof_chunks gives chunk i of a proof of n bytes: ceil(n/64) bytes
// until the proof ends, the last one shorter, then none.
func ChunkLen(n, i int) int {
	size := (n + TotalChunks - 1) / TotalChunks
	start := i * size
	switch {
	case start >= n:
		return 0
	case n-start < size:
		return n - start
	}
	return size
}

// Chunks is compute_proof_chunks: proof's 64 chunks, which share its bytes.
func Chunks(proof []byte) [TotalChunks][]byte {
	var out [TotalChunks][]byte
	size := (len(proof) + TotalChunks - 1) / TotalChunks
	for i := range out {
		start := min(i*size, len(proof))
		out[i] = proof[start : start+ChunkLen(len(proof), i) : start+ChunkLen(len(proof), i)]
	}
	return out
}

// Join is the proof the 64 chunks make, if each has the length compute_proof_chunks gives it in a
// proof of their total length: the check EIP-8529 allows in place of the root's, once every chunk's
// branch was checked against the header's root.
func Join(chunks *[TotalChunks][]byte) ([]byte, bool) {
	n := 0
	for _, c := range chunks {
		n += len(c)
	}
	if n > MaxProofSize {
		return nil, false
	}
	proof := make([]byte, 0, n)
	for i, c := range chunks {
		if len(c) != ChunkLen(n, i) {
			return nil, false
		}
		proof = append(proof, c...)
	}
	return proof, true
}

// Tree is the Merkle tree over a proof's chunks: node 1 is proof_chunks_root, node 64 + i the
// SHA-256 of chunk i, and node j the SHA-256 of nodes 2j and 2j + 1 (hash_tree_root of a
// Vector[Bytes32, 64]).
type Tree [2 * TotalChunks]Root

// NewTree is the tree over chunks.
func NewTree(chunks *[TotalChunks][]byte) *Tree {
	var t Tree
	for i, c := range chunks {
		t[TotalChunks+i] = sha256.Sum256(c)
	}
	for j := TotalChunks - 1; j >= 1; j-- {
		t[j] = pair(&t[2*j], &t[2*j+1])
	}
	return &t
}

// Root is proof_chunks_root.
func (t *Tree) Root() Root { return t[1] }

// Leaf is the SHA-256 of chunk i.
func (t *Tree) Leaf(i int) Root { return t[TotalChunks+i] }

// Branch is chunk i's chunk_inclusion_proof.
func (t *Tree) Branch(i int) Branch {
	var b Branch
	at := TotalChunks + i
	for level := range b {
		b[level] = t[at^1]
		at >>= 1
	}
	return b
}

// ProofChunksRoot is compute_proof_chunks_root, the root the aggregator puts in its header.
func ProofChunksRoot(proof []byte) Root {
	chunks := Chunks(proof)
	return NewTree(&chunks).Root()
}

// VerifyBranch is verify_proof_chunk_inclusion_proof: whether branch leads from chunk, at index i, to
// root. It reads only the index's low Depth bits, as is_valid_merkle_branch does, so the index's
// bound is the caller's.
func VerifyBranch(i int, chunk []byte, branch *Branch, root Root) bool {
	v := Root(sha256.Sum256(chunk))
	for level := range branch {
		if i>>level&1 == 0 {
			v = pair(&v, &branch[level])
		} else {
			v = pair(&branch[level], &v)
		}
	}
	return v == root
}

func pair(left, right *Root) Root {
	var b [64]byte
	copy(b[:32], left[:])
	copy(b[32:], right[:])
	return sha256.Sum256(b[:])
}

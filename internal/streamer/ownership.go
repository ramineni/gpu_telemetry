package streamer

import (
	"slices"

	"github.com/cespare/xxhash/v2"
)

// Owner returns the streamer in peers that sends the GPU, or "" if there are
// none. It is rendezvous hashing: every streamer gets a score for the GPU, and
// the highest score wins.
//
// Streamers do not talk to each other. They all run this on the same list, so
// they all reach the same answer. When a streamer joins or leaves, only the
// GPUs it wins or loses change hands; the rest stay where they were, which a
// plain "hash modulo count" would not do.
//
// The score is a fast, well-mixed hash of the two names (xxhash), so the GPUs
// spread evenly. The result does not depend on the order of peers.
func Owner(gpuUUID string, peers []string) string {
	var owner string
	var best uint64
	for _, p := range peers {
		// The separator stops ("ab","c") scoring like ("a","bc").
		score := xxhash.Sum64String(p + "\x00" + gpuUUID)
		// A tie is practically impossible, but must still give one answer.
		if owner == "" || score > best || (score == best && p < owner) {
			owner, best = p, score
		}
	}
	return owner
}

// ownedBy returns the indexes in gpus of the GPUs that self owns.
func ownedBy(self string, peers []string, gpus []RecordedGPU) []int {
	var owned []int
	for i, g := range gpus {
		if Owner(g.UUID, peers) == self {
			owned = append(owned, i)
		}
	}
	return slices.Clip(owned)
}

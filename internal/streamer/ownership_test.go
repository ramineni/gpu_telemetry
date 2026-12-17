package streamer

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testGPUs returns n GPUs with UUIDs like the real ones.
func testGPUs(n int) []RecordedGPU {
	gpus := make([]RecordedGPU, n)
	for i := range gpus {
		gpus[i] = RecordedGPU{UUID: fmt.Sprintf("GPU-%08x-86f3-7a43-b711-%012x", i*2654435761, i)}
	}
	return gpus
}

func owners(peers []string, gpus []RecordedGPU) map[string]string {
	m := make(map[string]string, len(gpus))
	for _, g := range gpus {
		m[g.UUID] = Owner(g.UUID, peers)
	}
	return m
}

func TestOwnerNeedsSomeoneToOwn(t *testing.T) {
	assert.Equal(t, "", Owner("GPU-a", nil))
	assert.Equal(t, "10.0.0.1", Owner("GPU-a", []string{"10.0.0.1"}), "alone, a streamer owns everything")
}

func TestOwnerDoesNotDependOnTheOrderOfPeers(t *testing.T) {
	a := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}
	b := slices.Clone(a)
	slices.Reverse(b)
	assert.Equal(t, owners(a, testGPUs(247)), owners(b, testGPUs(247)))
}

func TestEveryGPUHasExactlyOneOwnerAndTheWorkIsSpreadOut(t *testing.T) {
	gpus := testGPUs(247)
	for _, n := range []int{2, 3, 5, 10} {
		var peers []string
		for i := range n {
			peers = append(peers, fmt.Sprintf("10.244.%d.%d", i, 10+i*7))
		}
		seen := make(map[int]string)
		for _, self := range peers {
			owned := ownedBy(self, peers, gpus)
			// No streamer should get less than half, or more than double, its fair share.
			assert.Greater(t, len(owned), len(gpus)/n/2, "%d streamers: %s", n, self)
			assert.Less(t, len(owned), len(gpus)/n*2, "%d streamers: %s", n, self)
			for _, i := range owned {
				require.NotContains(t, seen, i, "GPU %d is owned twice", i)
				seen[i] = self
			}
		}
		assert.Len(t, seen, len(gpus), "%d streamers: every GPU has an owner", n)
	}
}

func TestOnlyTheGPUsOfAStreamerThatLeavesChangeHands(t *testing.T) {
	gpus := testGPUs(247)
	peers := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	before := owners(peers, gpus)

	// One streamer goes away.
	after := owners([]string{"10.0.0.1", "10.0.0.3"}, gpus)
	moved := 0
	for uuid, was := range before {
		if was == "10.0.0.2" {
			assert.NotEqual(t, "10.0.0.2", after[uuid])
			moved++
		} else {
			assert.Equal(t, was, after[uuid], "a GPU of a streamer that stayed must not move")
		}
	}
	assert.Greater(t, moved, 0)

	// One joins: GPUs may only move to it.
	joined := owners(append(slices.Clone(peers), "10.0.0.4"), gpus)
	for uuid, was := range before {
		if joined[uuid] != was {
			assert.Equal(t, "10.0.0.4", joined[uuid], "a GPU may move only to the new streamer")
		}
	}
}

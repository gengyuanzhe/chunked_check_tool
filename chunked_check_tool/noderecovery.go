// noderecovery.go — background recovery of isolated nodes.
//
// Isolation would last for the life of the process — too harsh for
// hour-long runs where an ops restart of one node's S3 process would cost
// its capacity until the run ends. So a background prober (AGENTS.md §4,
// invariant 10) re-admits an isolated node after nodeRecoverSuccesses
// consecutive healthy probes, one round every node_recover_probe_interval
// seconds (60 unless configured), resetting its fault count so the node
// must accumulate a fresh threshold of faults to be isolated again.
package main

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// nodeRecoverSuccesses is how many consecutive healthy probe rounds an
// isolated node needs before it is readmitted. Two rounds at the default
// 60s interval means a node must look healthy for ~2 minutes straight.
const nodeRecoverSuccesses = 2

// probeNode reports whether the S3 process on endpoint is answering. The
// probe is a HEAD bucket through a throwaway client (one fresh connection
// per round — isolated nodes are rare, so this is a connection per minute
// at most). The health criterion mirrors how nodes get isolated: any
// coherent S3 answer (2xx, 404, 403, ...) counts as healthy, while
// transport faults and 5xx (!isNodeFaultErr) do not — recovery requires the
// faults that caused the isolation to have stopped.
func probeNode(cfg *Config, bucket, endpoint string) bool {
	client, err := NewAWSClient(endpoint, cfg.AK, cfg.SK, cfg.Scheme == "https",
		time.Duration(cfg.DialTimeout)*time.Second, time.Duration(cfg.ResponseHeaderTimeout)*time.Second)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	return !isNodeFaultErr(err)
}

// recoveryRound probes every isolated node once. A node failing its probe
// has its consecutive-success streak reset; a node reaching
// nodeRecoverSuccesses is readmitted (Unmark resets its fault count).
func recoveryRound(pool *NodePool, probe func(idx int) bool, successes map[int]int) {
	for _, idx := range pool.FailedNodes() {
		if !probe(idx) {
			delete(successes, idx)
			continue
		}
		successes[idx]++
		if successes[idx] >= nodeRecoverSuccesses {
			pool.Unmark(idx)
			delete(successes, idx)
		}
	}
}

// startNodeRecovery launches the background prober goroutine. An interval
// <= 0 starts no prober, so isolation is permanent for the process
// lifetime; a loaded config never carries one, because LoadConfig fills 0
// with the default. Both callers pass context.Background(), which nothing
// cancels, and the tool installs no signal handler, so the goroutine runs
// until the process ends — by Ctrl-C or a kill, like everything else.
func startNodeRecovery(ctx context.Context, pool *NodePool, cfg *Config, bucket string) {
	if cfg.NodeRecoverProbeInterval <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(time.Duration(cfg.NodeRecoverProbeInterval) * time.Second)
		defer ticker.Stop()
		successes := make(map[int]int)
		probe := func(idx int) bool {
			return probeNode(cfg, bucket, pool.Endpoint(idx))
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				recoveryRound(pool, probe, successes)
			}
		}
	}()
}

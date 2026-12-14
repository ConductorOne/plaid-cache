// Copyright 2026 The plaid-cache authors. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package reapi

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/protobuf/proto"

	"github.com/conductorone/plaid-cache/internal/bazel"
)

const (
	// outputMetadataLimit bounds one observation so a malicious cache entry cannot turn
	// an action-cache lookup into unbounded metadata work.
	outputMetadataLimit = 16 << 20

	// rrccClosureConcurrency bounds concurrent shared-tier presence probes for
	// one repository-contents Tree.
	rrccClosureConcurrency = 16
)

// rrccClosureCheckTimeout bounds remote closure verification so a cold
// shared-tier lookup degrades to a cache miss instead of stalling
// GetActionResult until the client's RPC deadline expires. Var for tests.
var rrccClosureCheckTimeout = 5 * time.Second

// RRCCMetricsSnapshot reports local-closure observations for Bazel's experimental
// remote repository-contents cache entries.
type RRCCMetricsSnapshot struct {
	Complete      int64
	MarkerMissing int64
	TreeMissing   int64
	FileMissing   int64
	TimedOut      int64
	Malformed     int64
}

type rrccMetrics struct {
	complete      atomic.Int64
	markerMissing atomic.Int64
	treeMissing   atomic.Int64
	fileMissing   atomic.Int64
	timedOut      atomic.Int64
	malformed     atomic.Int64
}

// Snapshot returns the current RRCC local-closure observation counts.
func (m *rrccMetrics) Snapshot() RRCCMetricsSnapshot {
	return RRCCMetricsSnapshot{
		Complete:      m.complete.Load(),
		MarkerMissing: m.markerMissing.Load(),
		TreeMissing:   m.treeMissing.Load(),
		FileMissing:   m.fileMissing.Load(),
		TimedOut:      m.timedOut.Load(),
		Malformed:     m.malformed.Load(),
	}
}

// RRCCMetrics returns local-only closure observations accumulated by this REAPI server.
func (s *Server) RRCCMetrics() RRCCMetricsSnapshot { return s.rrccMetrics.Snapshot() }

// validateRRCCLocalClosure accepts ordinary action results and synthetic
// repository-cache results whose complete closure is available locally or from
// the shared tier. A missing body is a cache miss: returning the ActionResult
// would make Bazel fail later while lazily reading the injected repository.
func (s *Server) validateRRCCLocalClosure(ctx context.Context, result *repb.ActionResult) bool {
	marker, tree, ok := rrccOutputs(result)
	if !ok {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, rrccClosureCheckTimeout)
	defer cancel()

	if !s.hasCAS(ctx, marker) {
		if ctx.Err() != nil {
			s.rrccMetrics.timedOut.Add(1)
			s.logf("bazel grpc: rrcc local closure timed out checking marker %s: %v", marker.GetHash(), ctx.Err())
			return false
		}
		s.rrccMetrics.markerMissing.Add(1)
		s.logf("bazel grpc: rrcc local closure missing marker %s", marker.GetHash())
		return false
	}
	treeDigest, err := digest(tree)
	if err != nil {
		s.rrccMetrics.malformed.Add(1)
		s.logf("bazel grpc: rrcc local closure has malformed tree digest: %v", err)
		return false
	}
	file, size, ok := s.store.Open(ctx, bazel.KindCAS, treeDigest)
	if !ok {
		if ctx.Err() != nil {
			s.rrccMetrics.timedOut.Add(1)
			s.logf("bazel grpc: rrcc local closure timed out opening tree %s: %v", tree.GetHash(), ctx.Err())
			return false
		}
		s.rrccMetrics.treeMissing.Add(1)
		s.logf("bazel grpc: rrcc local closure missing tree %s", tree.GetHash())
		return false
	}
	defer func() { _ = file.Close() }()
	if size > outputMetadataLimit {
		s.rrccMetrics.malformed.Add(1)
		s.logf("bazel grpc: rrcc local closure tree %s is %d bytes, refusing to inspect", tree.GetHash(), size)
		return false
	}
	body, err := io.ReadAll(io.LimitReader(file, outputMetadataLimit))
	if err != nil {
		s.rrccMetrics.malformed.Add(1)
		s.logf("bazel grpc: read rrcc tree %s: %v", tree.GetHash(), err)
		return false
	}
	var contents repb.Tree
	if err := proto.Unmarshal(body, &contents); err != nil {
		s.rrccMetrics.malformed.Add(1)
		s.logf("bazel grpc: rrcc tree %s does not parse: %v", tree.GetHash(), err)
		return false
	}

	// Collect unique non-empty file digests that are not already resident
	// locally, rejecting malformed digests before issuing any remote probes.
	seen := make(map[bazel.Digest]struct{})
	var remoteProbes []bazel.Digest
	for _, directory := range append([]*repb.Directory{contents.GetRoot()}, contents.GetChildren()...) {
		for _, node := range directory.GetFiles() {
			d := node.GetDigest()
			parsed, err := digest(d)
			if err != nil {
				s.rrccMetrics.fileMissing.Add(1)
				s.logf("bazel grpc: rrcc local closure invalid file digest %q: %v", d.GetHash(), err)
				return false
			}
			if d.GetSizeBytes() == 0 {
				if parsed != emptyDigest {
					s.rrccMetrics.fileMissing.Add(1)
					s.logf("bazel grpc: rrcc local closure zero-size non-empty digest %s", d.GetHash())
					return false
				}
				continue
			}
			if parsed == emptyDigest {
				s.rrccMetrics.fileMissing.Add(1)
				s.logf("bazel grpc: rrcc local closure nonzero-size empty digest %s", d.GetHash())
				return false
			}
			if _, dup := seen[parsed]; dup {
				continue
			}
			seen[parsed] = struct{}{}
			if !s.store.Has(ctx, bazel.KindCAS, parsed) {
				remoteProbes = append(remoteProbes, parsed)
			}
		}
	}

	if len(remoteProbes) > 0 && !s.probeRemoteCAS(ctx, remoteProbes) {
		return false
	}
	if ctx.Err() != nil {
		s.rrccMetrics.timedOut.Add(1)
		s.logf("bazel grpc: rrcc local closure timed out: %v", ctx.Err())
		return false
	}
	s.rrccMetrics.complete.Add(1)
	return true
}

// probeRemoteCAS checks a deduplicated slice of CAS digests against the shared
// tier concurrently, canceling remaining probes as soon as any digest is absent
// or the closure timeout expires.
func (s *Server) probeRemoteCAS(ctx context.Context, digests []bazel.Digest) bool {
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workers := min(rrccClosureConcurrency, len(digests))
	ch := make(chan bazel.Digest, workers)
	var missing atomic.Bool
	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range ch {
				if probeCtx.Err() != nil {
					return
				}
				if !s.store.HasRemote(probeCtx, bazel.KindCAS, d) {
					// Distinguish a genuine miss from parent timeout/cancellation
					// so slow shared-tier probes are not reported as missing files.
					if ctx.Err() != nil {
						return
					}
					if missing.CompareAndSwap(false, true) {
						s.rrccMetrics.fileMissing.Add(1)
						s.logf("bazel grpc: rrcc local closure missing file %s", d)
						cancel()
					}
					return
				}
			}
		}()
	}

feed:
	for _, d := range digests {
		select {
		case ch <- d:
		case <-probeCtx.Done():
			break feed
		}
	}
	close(ch)
	wg.Wait()

	if missing.Load() {
		return false
	}
	if ctx.Err() != nil {
		s.rrccMetrics.timedOut.Add(1)
		s.logf("bazel grpc: rrcc local closure timed out probing %d remote files: %v", len(digests), ctx.Err())
		return false
	}
	return true
}

// hasCAS includes the implicit empty blob without probing either storage tier.
func (s *Server) hasCAS(ctx context.Context, d *repb.Digest) bool {
	parsed, err := digest(d)
	if err != nil || ctx.Err() != nil {
		return false
	}
	if d.GetSizeBytes() == 0 {
		return parsed == emptyDigest
	}
	return parsed != emptyDigest && (s.store.Has(ctx, bazel.KindCAS, parsed) || s.store.HasRemote(ctx, bazel.KindCAS, parsed))
}

// rrccOutputs recognizes Bazel's synthetic remote repository-contents result shape.
func rrccOutputs(result *repb.ActionResult) (marker, tree *repb.Digest, ok bool) {
	for _, output := range result.GetOutputFiles() {
		if output.GetPath() == ".recorded_inputs" {
			marker = output.GetDigest()
		}
	}
	for _, output := range result.GetOutputDirectories() {
		if output.GetPath() == "repo_contents" {
			tree = output.GetTreeDigest()
		}
	}
	return marker, tree, marker != nil && tree != nil
}

// Copyright 2026 The plaid-cache authors. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package reapi

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/conductorone/plaid-cache/internal/bazel"
	"github.com/conductorone/plaid-cache/internal/ids"
)

// TestRRCCLocalClosureMetrics records a complete synthetic repository closure.
func TestRRCCLocalClosureMetrics(t *testing.T) {
	h := newHarness(t)
	marker := []byte("recorded inputs")
	file := []byte("package refactor")
	putBlob(t, h, marker)
	putBlob(t, h, file)
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{{Name: "BUILD.bazel", Digest: digestOf(file)}}}}
	treeDigest := putTree(t, h, tree)
	action := digestOf([]byte("rrcc complete"))

	putRRCCActionResult(t, h, action, digestOf(marker), treeDigest)
	if _, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); err != nil {
		t.Fatalf("GetActionResult: %v", err)
	}
	if got := h.srv.RRCCMetrics(); got.Complete != 1 {
		t.Fatalf("RRCCMetrics = %+v, want one complete closure", got)
	}
}

// TestRRCCLocalClosureAcceptsEmptyFiles keeps implicit root and nested files readable on a repository hit.
func TestRRCCLocalClosureAcceptsEmptyFiles(t *testing.T) {
	h := newHarness(t)
	marker := []byte("recorded inputs")
	file := []byte("package refactor")
	putBlob(t, h, marker)
	putBlob(t, h, file)
	empty := digestOf(nil)
	child := &repb.Directory{Files: []*repb.FileNode{{Name: "empty.txt", Digest: empty}}}
	childBody, err := proto.Marshal(child)
	if err != nil {
		t.Fatalf("marshal Directory: %v", err)
	}
	tree := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{Name: "empty.txt", Digest: empty},
				{Name: "BUILD.bazel", Digest: digestOf(file)},
			},
			Directories: []*repb.DirectoryNode{{Name: "nested", Digest: digestOf(childBody)}},
		},
		Children: []*repb.Directory{child},
	}
	treeDigest := putTree(t, h, tree)
	action := digestOf([]byte("rrcc empty files"))
	putRRCCActionResult(t, h, action, digestOf(marker), treeDigest)

	got, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action})
	if err != nil {
		t.Fatalf("GetActionResult: %v", err)
	}
	want := &repb.ActionResult{
		OutputFiles:       []*repb.OutputFile{{Path: ".recorded_inputs", Digest: digestOf(marker)}},
		OutputDirectories: []*repb.OutputDirectory{{Path: "repo_contents", TreeDigest: treeDigest}},
	}
	if !proto.Equal(got, want) {
		t.Fatalf("GetActionResult = %v, want %v", got, want)
	}
	body, err := download(t, h, readName(empty))
	if err != nil || len(body) != 0 {
		t.Fatalf("Read empty file = %q, %v, want zero bytes and no error", body, err)
	}
	if h.store.Has(ctx(t), bazel.KindCAS, emptyDigest) {
		t.Fatal("empty blob was physically stored")
	}
}

// TestRRCCLocalClosureRejectsInvalidFileDigests prevents the implicit empty blob from bypassing validation.
func TestRRCCLocalClosureRejectsInvalidFileDigests(t *testing.T) {
	file := []byte("stored non-empty file")
	for _, tt := range []struct {
		name   string
		digest *repb.Digest
	}{
		{name: "nil"},
		{name: "malformed hash", digest: &repb.Digest{Hash: "not-sha256"}},
		{name: "negative size", digest: &repb.Digest{Hash: emptyDigest.String(), SizeBytes: -1}},
		{name: "empty hash with nonzero size", digest: &repb.Digest{Hash: emptyDigest.String(), SizeBytes: 1}},
		{name: "nonempty hash with zero size", digest: &repb.Digest{Hash: digestOf(file).GetHash()}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			marker := []byte("recorded inputs")
			putBlob(t, h, marker)
			putBlob(t, h, file)
			tree := putTree(t, h, &repb.Tree{Root: &repb.Directory{
				Files: []*repb.FileNode{{Name: "invalid.txt", Digest: tt.digest}},
			}})
			action := digestOf([]byte("rrcc invalid file " + tt.name))
			putRRCCActionResult(t, h, action, digestOf(marker), tree)
			if _, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); status.Code(err) != codes.NotFound {
				t.Fatalf("GetActionResult = %v, want NotFound", err)
			}
		})
	}
}

// TestRRCCLocalClosureMetricsRecordsMissingMarker turns a missing repository marker into a miss.
func TestRRCCLocalClosureMetricsRecordsMissingMarker(t *testing.T) {
	h := newHarness(t)
	action := digestOf([]byte("rrcc missing marker"))
	missingMarker := digestOf([]byte("missing marker"))
	tree := putTree(t, h, &repb.Tree{})

	putRRCCActionResult(t, h, action, missingMarker, tree)
	if _, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetActionResult = %v, want NotFound", err)
	}
	if got := h.srv.RRCCMetrics(); got.MarkerMissing != 1 {
		t.Fatalf("RRCCMetrics = %+v, want one missing marker", got)
	}
}

// TestRRCCLocalClosureMetricsRecordsMissingTree turns a missing repository Tree into a miss.
func TestRRCCLocalClosureMetricsRecordsMissingTree(t *testing.T) {
	h := newHarness(t)
	marker := []byte("recorded inputs")
	putBlob(t, h, marker)
	action := digestOf([]byte("rrcc missing tree"))
	missingTree := digestOf([]byte("missing Tree"))

	putRRCCActionResult(t, h, action, digestOf(marker), missingTree)
	if _, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetActionResult = %v, want NotFound", err)
	}
	if got := h.srv.RRCCMetrics(); got.TreeMissing != 1 {
		t.Fatalf("RRCCMetrics = %+v, want one missing tree", got)
	}
}

// TestRRCCLocalClosureMetricsRecordsMissingFile turns a missing nested repository file into a miss.
func TestRRCCLocalClosureMetricsRecordsMissingFile(t *testing.T) {
	h := newHarness(t)
	marker := []byte("recorded inputs")
	putBlob(t, h, marker)
	missing := digestOf([]byte("missing BUILD.bazel"))
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
		{Name: "empty.txt", Digest: digestOf(nil)},
		{Name: "BUILD.bazel", Digest: missing},
	}}}
	treeDigest := putTree(t, h, tree)
	action := digestOf([]byte("rrcc missing file"))

	putRRCCActionResult(t, h, action, digestOf(marker), treeDigest)
	if _, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetActionResult = %v, want NotFound", err)
	}
	if got := h.srv.RRCCMetrics(); got.FileMissing != 1 {
		t.Fatalf("RRCCMetrics = %+v, want one missing file", got)
	}
}

// TestRRCCLocalClosureMetricsIgnoreOrdinaryActions keeps normal action-cache hits off RRCC metrics.
func TestRRCCLocalClosureMetricsIgnoreOrdinaryActions(t *testing.T) {
	h := newHarness(t)
	action := digestOf([]byte("ordinary action"))
	putBlob(t, h, []byte("ordinary"))
	if _, err := h.ac.UpdateActionResult(ctx(t), &repb.UpdateActionResultRequest{ActionDigest: action, ActionResult: result(0, "ordinary")}); err != nil {
		t.Fatalf("UpdateActionResult: %v", err)
	}
	if _, err := h.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); err != nil {
		t.Fatalf("GetActionResult: %v", err)
	}
	if got := h.srv.RRCCMetrics(); got != (RRCCMetricsSnapshot{}) {
		t.Fatalf("RRCCMetrics = %+v, want zero", got)
	}
}

// TestRRCCLocalClosureDeduplicatesAndParallelizesRemoteProbes verifies that
// identical file digests across a Tree are probed once against the shared tier
// and distinct remote files are probed concurrently via HasObject.
func TestRRCCLocalClosureDeduplicatesAndParallelizesRemoteProbes(t *testing.T) {
	shared := &rrccProbeRemote{
		sharedActionCache: sharedActionCache{uploads: make(chan struct{}, 32)},
		barrier:           make(chan struct{}),
	}
	writer := newHarnessWithRemote(t, true, nil, shared)
	reader := newHarnessWithRemote(t, true, nil, shared)

	marker := []byte("recorded inputs")
	fileA := []byte("file A")
	fileB := []byte("file B")
	putBlob(t, writer, marker)
	shared.waitForUpload(t)
	putBlob(t, writer, fileA)
	shared.waitForUpload(t)
	putBlob(t, writer, fileB)
	shared.waitForUpload(t)

	digestA := digestOf(fileA)
	digestB := digestOf(fileB)
	tree := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{Name: "a1.txt", Digest: digestA},
				{Name: "a2.txt", Digest: digestA},
				{Name: "b1.txt", Digest: digestB},
				{Name: "b2.txt", Digest: digestB},
			},
		},
	}
	treeDigest := putTree(t, writer, tree)
	shared.waitForUpload(t)

	action := digestOf([]byte("rrcc cold remote probes"))
	putRRCCActionResult(t, writer, action, digestOf(marker), treeDigest)
	shared.waitForUpload(t)

	// Require two concurrent HasObject probes for fileA and fileB to arrive
	// before releasing either; serial probing would deadlock until timeout.
	shared.targetIDs = map[ids.OutputID]struct{}{
		mustOutputID(t, digestA): {},
		mustOutputID(t, digestB): {},
	}
	shared.armBarrier.Store(true)

	if _, err := reader.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action}); err != nil {
		t.Fatalf("GetActionResult on cold node: %v", err)
	}
	if got := reader.srv.RRCCMetrics(); got.Complete != 1 {
		t.Fatalf("RRCCMetrics = %+v, want Complete=1", got)
	}
	if got := shared.targetHeadCalls.Load(); got != 2 {
		t.Fatalf("HasObject calls for deduplicated fileA/fileB = %d, want 2", got)
	}
}

func TestRRCCLocalClosureTimeoutDegradesToNotFound(t *testing.T) {
	prevTimeout := rrccClosureCheckTimeout
	rrccClosureCheckTimeout = 100 * time.Millisecond
	t.Cleanup(func() { rrccClosureCheckTimeout = prevTimeout })

	shared := &rrccProbeRemote{
		sharedActionCache: sharedActionCache{uploads: make(chan struct{}, 32)},
		barrier: make(chan struct{}),
	}
	writer := newHarnessWithRemote(t, true, nil, shared)
	reader := newHarnessWithRemote(t, true, nil, shared)

	marker := []byte("recorded inputs timeout")
	fileA := []byte("slow remote file")
	putBlob(t, writer, marker)
	shared.waitForUpload(t)
	putBlob(t, writer, fileA)
	shared.waitForUpload(t)

	digestA := digestOf(fileA)
	treeDigest := putTree(t, writer, &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{{Name: "slow.txt", Digest: digestA}},
		},
	})
	shared.waitForUpload(t)

	action := digestOf([]byte("rrcc closure timeout"))
	putRRCCActionResult(t, writer, action, digestOf(marker), treeDigest)
	shared.waitForUpload(t)

	shared.blockIDs = map[ids.OutputID]struct{}{mustOutputID(t, digestA): {}}
	_, err := reader.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("GetActionResult error = %v, want NotFound on closure timeout", err)
	}
	if got := reader.srv.RRCCMetrics(); got.TimedOut != 1 || got.FileMissing != 0 {
		t.Fatalf("RRCCMetrics = %+v, want TimedOut=1 FileMissing=0", got)
	}
}

func TestRRCCLocalClosureSkipsLocalDigestsAndCancelsOnMiss(t *testing.T) {
	shared := &rrccProbeRemote{
		sharedActionCache: sharedActionCache{uploads: make(chan struct{}, 32)},
		barrier: make(chan struct{}),
	}
	writer := newHarnessWithRemote(t, true, nil, shared)
	reader := newHarnessWithRemote(t, true, nil, shared)

	marker := []byte("recorded inputs mixed")
	localFile := []byte("already local file")
	slowFile := []byte("slow remote file canceled on miss")
	missingFile := []byte("absent remote file")
	putBlob(t, writer, marker)
	shared.waitForUpload(t)
	putBlob(t, writer, slowFile)
	shared.waitForUpload(t)
	// Stage localFile directly on reader so it is resident locally.
	putBlob(t, reader, localFile)
	shared.waitForUpload(t)

	localDigest := digestOf(localFile)
	slowDigest := digestOf(slowFile)
	missingDigest := digestOf(missingFile)
	treeDigest := putTree(t, writer, &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{Name: "local.txt", Digest: localDigest},
				{Name: "slow.txt", Digest: slowDigest},
				{Name: "missing.txt", Digest: missingDigest},
			},
		},
	})
	shared.waitForUpload(t)

	action := digestOf([]byte("rrcc mixed local and missing remote"))
	putRRCCActionResult(t, writer, action, digestOf(marker), treeDigest)
	shared.waitForUpload(t)

	shared.forbidIDs = map[ids.OutputID]struct{}{mustOutputID(t, localDigest): {}}
	shared.blockIDs = map[ids.OutputID]struct{}{mustOutputID(t, slowDigest): {}}

	_, err := reader.ac.GetActionResult(ctx(t), &repb.GetActionResultRequest{ActionDigest: action})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("GetActionResult error = %v, want NotFound on missing remote file", err)
	}
	if got := shared.forbiddenCalls.Load(); got != 0 {
		t.Fatalf("HasObject called %d times for already-local digest, want 0", got)
	}
	if got := reader.srv.RRCCMetrics(); got.FileMissing != 1 || got.TimedOut != 0 {
		t.Fatalf("RRCCMetrics = %+v, want FileMissing=1 TimedOut=0", got)
	}
}

type rrccProbeRemote struct {
	sharedActionCache
	armBarrier      atomic.Bool
	targetIDs       map[ids.OutputID]struct{}
	blockIDs        map[ids.OutputID]struct{}
	forbidIDs       map[ids.OutputID]struct{}
	targetHeadCalls atomic.Int32
	forbiddenCalls  atomic.Int32
	barrierOnce     sync.Once
	barrier         chan struct{}
}

func (r *rrccProbeRemote) HasObject(ctx context.Context, output ids.OutputID) (bool, error) {
	if _, forbidden := r.forbidIDs[output]; forbidden {
		r.forbiddenCalls.Add(1)
	}
	if _, blocked := r.blockIDs[output]; blocked {
		<-ctx.Done()
		return false, ctx.Err()
	}
	if r.armBarrier.Load() {
		if _, isTarget := r.targetIDs[output]; isTarget {
			if r.targetHeadCalls.Add(1) >= 2 {
				r.barrierOnce.Do(func() { close(r.barrier) })
			}
			select {
			case <-r.barrier:
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(3 * time.Second):
				return false, context.DeadlineExceeded
			}
		}
	}
	return r.sharedActionCache.HasObject(ctx, output)
}

func mustOutputID(t *testing.T, d *repb.Digest) ids.OutputID {
	t.Helper()
	parsed, err := bazel.ParseDigest(d.GetHash())
	if err != nil {
		t.Fatalf("ParseDigest(%q): %v", d.GetHash(), err)
	}
	return ids.OutputID(parsed)
}

// putRRCCActionResult stores Bazel's synthetic repository-cache result shape.
func putRRCCActionResult(t *testing.T, h *harness, action, marker, tree *repb.Digest) {
	t.Helper()
	result := &repb.ActionResult{
		OutputFiles:       []*repb.OutputFile{{Path: ".recorded_inputs", Digest: marker}},
		OutputDirectories: []*repb.OutputDirectory{{Path: "repo_contents", TreeDigest: tree}},
	}
	if _, err := h.ac.UpdateActionResult(ctx(t), &repb.UpdateActionResultRequest{ActionDigest: action, ActionResult: result}); err != nil {
		t.Fatalf("UpdateActionResult: %v", err)
	}
}

// putTree stores a Tree as a CAS blob and returns its digest.
func putTree(t *testing.T, h *harness, tree *repb.Tree) *repb.Digest {
	t.Helper()
	body, err := proto.Marshal(tree)
	if err != nil {
		t.Fatalf("marshal Tree: %v", err)
	}
	putBlob(t, h, body)
	return digestOf(body)
}

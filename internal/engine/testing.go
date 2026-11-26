package engine

// Test-only fault injection surface.
//
// This file exists so external black-box test packages (internal/server,
// internal/client, cmd/little-db) can exercise durability failure paths
// that are otherwise unreachable without real kernel/filesystem fault
// injection: an fsync that fails AFTER the record has been appended and
// flushed into the page cache.
//
// The hooks are plain package-level variables defaulting to nil, so they
// carry zero production overhead and are never set outside test binaries.
// They mirror the package-private hooks in manifest.go used by the
// engine's own tests; the exported wrappers below simply give external
// packages a typed, documented entry point instead of reaching into
// engine internals.

// SetSegmentSyncHookForTest installs (or clears, with nil) a hook invoked
// by segment.sync after the write buffer is flushed but before the real
// fsync. A non-nil hook return makes the sync fail with that error while
// the appended record stays visible to readers — the exact shape of a
// failed durability barrier. The hook receives the segment id so a test
// can target a specific segment. Returns a cleanup function that restores
// the previous hook.
//
// MUST only be called from test code, before the engine under test
// performs the write being exercised, and the returned cleanup MUST run
// (typically via t.Cleanup) so parallel/downstream tests start clean.
func SetSegmentSyncHookForTest(hook func(segmentID uint32) error) func() {
	prev := testSegmentSyncHook
	testSegmentSyncHook = hook
	return func() { testSegmentSyncHook = prev }
}

// SetManifestPostRenameHookForTest installs (or clears, with nil) a hook
// invoked inside writeManifest after the tmp→final rename succeeds but
// before the directory fsync. A non-nil return is reported under
// ErrManifestPublishedButUncertain, driving rotateActive into the sticky
// write-disabled state. Returns a cleanup function that restores the
// previous hook. Test code only.
func SetManifestPostRenameHookForTest(hook func(dir string) error) func() {
	prev := testManifestPostRenameHook
	testManifestPostRenameHook = hook
	return func() { testManifestPostRenameHook = prev }
}

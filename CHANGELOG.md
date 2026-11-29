# Changelog

All notable changes to [anacrolix/possum](https://github.com/anacrolix/possum) are documented in this file.

## [v0.5.0] - 2026-11-30

File cloning on FreeBSD 15+, fixes for value punching that could destroy newly committed data or
leave snapshot readers on deleted files, and Go bindings that build with the cgo flag checks in Go
1.27.4 and 1.26.11. The Go module is released alongside as `go/v0.5.0`.

**Behaviour changes:** on FreeBSD, `POSSUM_EMULATE_FREEBSD` now only forces the `flock(2)` locking
fallback; file cloning is probed at runtime instead of being turned off (#6, `beeb4a4`).

Changes:

- Clone files on FreeBSD 15+ with `copy_file_range(COPY_FILE_RANGE_CLONE)`, instead of panicking
  with `unimplemented!()`. Kernels before 15.0 report cloning as unsupported so callers fall back
  (#6, `beeb4a4`)
- Fix value punching removing or truncating a values file when data was committed after the
  punching transaction's snapshot; it now only punches the deleted value's blocks if the file has
  grown (`52feba2`)
- Evict a values file's clone cache entry when punching removes the file, so snapshot readers can't
  map a deleted (and possibly reused) file and read wrong data (`5a2db1c`)
- Dropping a `Handle` now releases its clone cache and the snapshot directories it holds; the value
  puncher thread only keeps a weak reference (#7, `995bb8a`)
- Go: build with Go 1.27.4 and 1.26.11, which reject `-l:libpossum.a` and scan `-L` directories for
  LLVM bitcode (CVE-2026-97038). The static library is now linked with
  `-Wl,-Bstatic -lpossum -Wl,-Bdynamic` (#9, `4d743ae`)
- Go: new `testlink` package that provides the library search path for tests (`9d91a37`)
- Internal: simpler `ExclusiveFile` pool, lint fixes (`9801776`, `cd856a3`)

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

## [v0.4.0] - 2025-06-23

Changes:

- Go: link libpossum statically on Linux, generate `possum.h` during the build, and fix the cgo
  `LDFLAGS` (`603497f`, `0879105`, `16521a9`, `8789448`)
- Add a database info command, and hide unpunchable missing holes by default (`92bae46`,
  `de0231b`)
- Go tests use go-quicktest/qt (`f98395b`)

## [go/v0.3.2] - 2025-04-07

Go module only.

Changes:

- Fix the build with Go 1.24 (`e6e7402`)

## [v0.3.1] - 2025-03-04

Covers the untagged Rust versions v0.2.3 and v0.3.0 (the Go module was tagged `go/v0.1.0` and
`go/v0.2.0` at those commits).

Changes:

- `Handle` is reference counted in the C API and in Go, so readers and writers keep it alive
  (`35d8384`, `543f059`, `248cf0b`)
- Add writer rename, handle move prefix and handle delete prefix (`0b783f0`, `7d660fa`)
- File IDs are integers (`a9055b0`)
- Don't update `last_used` when the value is the same (`0246394`)
- Go: `Handle.NewWriter` returns an error, and errors from `possum_new` are handled (`b3a359b`,
  `cd1f614`)
- Treat `EXDEV` as file cloning being unsupported (`cd1f614`)
- FreeBSD support, using `flock(2)` and downgrading exclusive locks on commit (`13aee01`,
  `11cdf5d`, `c334d0b`, `d58af58`)
- Fix `read_at` beyond the end of a value overflowing, and a Rust `read_at` of 0 bytes being
  reported as `io.EOF` in Go (`1dc42d0`, `cd81066`)
- Run the value puncher until every value is punched (`475e2f3`)
- The patched libc and nix forks are no longer needed (`587e333`, `35d7f9c`, `7db70c5`)

## [v0.2.2] - 2024-02-27

Covers the untagged v0.2.0 and v0.2.1.

Changes:

- Windows support: file locking, sparse files, hole seeking and file cloning (`667c7ba`,
  `12133e4`, `71cef75`, `f4f60be`, `f9f35f4`)
- Work without file cloning, falling back to snapshots by locking file segments (`0cc304e`,
  `5348317`, `7f557c5`, `7f99c02`)
- Use open file description locks where available (`0c43934`)
- Expose `possum_cleanup_snapshots` (`3dd0bcc`)
- Go: streaming resource gets, `NoSuchKey` is `fs.ErrNotExist`, and `ReadAt` flags `io.EOF`
  (`b5a9e08`, `ca429d1`, `8fda5c9`)
- Fix an mmap bug (`2bb620a`)
- Documentation and API cleanup; README on crates.io (`51d674d`, `ff5d0fa`)

## [v0.1.2] - 2024-01-10

Changes:

- Linux support (`88ca7d2`)

## [v0.1.1] - 2024-01-10

First tagged release, published to crates.io as `possum-db`.

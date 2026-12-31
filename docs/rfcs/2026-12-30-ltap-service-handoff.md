# Atomic publication handoff and bounded service failures

Created on 2026-12-30

## Motivation

The [first service](2026-12-30-ltap-service.md) could lose a cut between
head lookup or publication and pin acquisition. Its singleton row and the
publisher's source lock covered object transfers. Simply moving uploads
out of those locks lets a collector remove a PUT before its manifest commits.

## Protocol

Use a fresh version 2 catalog database and prefix per registration. Stop
old writers and collectors and drain old readers. Never mix protocols.
Roll back with the isolated v1 database and prefix or rebuild.

* Under the state row lock, choose head and install its lease in one
  transaction. A publisher installs a handoff lease in the same commit
  as head, including on an identical retry. Pass its token and cut to
  the caller. Keep this one lease through the consuming snapshot.
  Lost replies leave bounded leases for server-clock expiry.
* In a READ COMMITTED catalog transaction take a shared transaction
  advisory lock before reading the proposal's parent. Upload fresh
  immutable UUIDs without holding the state row or publisher tree locks.
  Recheck epoch, parent and identity under the row lock at commit.
  The publisher takes its source guard after PUT and holds it through
  catalog commit. Independent SQL snapshot acquisition still requires
  its recursive primary SHARE barrier from before X through RR handoff.
* Commit logical GC under the state row lock. LIST without that lock.
  On the same connection take the exclusive transaction advisory lock
  after LIST and read live references in a subsequent statement.
  Concurrent uploads have committed or aborted by then. No future
  publication can adopt an orphan. Release locks before DELETE.
  A disconnected collector must abort before selecting deletion targets.
  Retry partial sweeps. A late orphan is eligible on the next sweep.
  This avoids a durable staging registry, expiry races and a second GC.
* Close a broken publisher pipe and reap the process. Preserve primary
  exceptions if releasing a pin fails. Use bounded length-prefixed
  result and error frames. Discard failed report channels. Verify
  UTF-8, NUL exclusion and caller privileges in PG. Use nonblocking
  Linux sockets with interrupts and one deadline.
* Build backup artifacts in private temporary locations on the target
  filesystem. Publish complete files without replacing existing names.
  Use inventory as the last completion marker and clean up on errors.
  Treat process death before completion as an incomplete backup.

## Validation

See the [review matrix](../features/ltap-storage/VERIFICATION.md#review-fixes).

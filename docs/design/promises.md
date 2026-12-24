---
title: What gMountie promises
sidebar_label: Promises
description: What a program can rely on after a write, a dropped connection or a server crash, and with several clients. Each promise names the test that checks it.
---

# What gMountie promises

**Status:** Living document

This page is the contract. Code, tests and the other pages follow it: a change that breaks a promise is a bug, and a new feature has to keep all of them. For the short version for users, see [Limits & FAQ](../limitations.md).

"The server has it" means that the server wrote the data to its file system. "On disk" means that the server also called `fsync`.

## Writing

| # | Promise |
|---|---|
| W1 | When `fsync` returns without an error, everything written to the file before it is on the server's disk. |
| W2 | When `close` returns without an error, the server has everything written through that descriptor. |
| W3 | Without either, the server has the data within about 2 seconds while it can be reached. If the client crashes earlier, it is lost. |
| W4 | Data that could not be stored is reported: by the write itself, or by the next `fsync` or `close`. |
| W5 | A program reads back what it wrote, at once, through any descriptor and any name of the file on the same mount. |

With the write cache (`wal.enabled`, experimental), W2 and W3 mean "in the client's log on disk" and not "on the server". W1 stays as it is.

## Several clients

| # | Promise |
|---|---|
| C1 | What one client has closed or synced, and every create, rename and delete, shows on the other clients right after the server pushed the news. While a client is cut off, it shows after the reconnect. |
| C2 | Until then, another client sees the old state of a file or the new one, never a mix. |
| C3 | Whoever gets a lock sees everything that the previous holder wrote. |
| C4 | Without locks, the last write wins. |
| C5 | Changes made on the server itself, past gMountie, show within 30 seconds. |

## Open files

| # | Promise |
|---|---|
| O1 | An open file stays the same file, whoever renames, replaces or deletes its name. |
| O2 | A deleted file works until its last descriptor is closed, but not across a server restart. |

## Failures

| # | Promise |
|---|---|
| F1 | A connection lost for less than the grace period (`server.session.grace_period`, 1 minute) does not show, except as a wait. Nothing fails, nothing is lost and nothing happens twice. |
| F2 | After a longer loss, files opened for writing and locks are gone: the program gets an error. Files opened for reading go on if they are still the same file. |
| F3 | A server crash or restart does not show for open files that have a name. Locks are lost. |
| F4 | An operation that was running when the server crashed may report an error although it was done, and an append may be in the file twice. It is never done in part, except for programs that need several calls, such as writing a new file. |

## How it is checked

`test/e2e/torture/faults_test.go` runs random operations from two clients, each on a line of its own, and compares every result with a model. Files stay open across operations. At random moments it cuts a line or crashes the server, also in the middle of an operation. It covers W1, W5, C1, C2, O1, O2, F1, F3 and F4, with and without the write cache, on every pull request and for longer every night.

Other tests cover W2 and W3 (`TestLogSurvivesALongOutage`), C3 (`TestLockedCounterLosesNoUpdate`) and F2 (`TestWriteFailsCleanlyOnReap`, `ReclaimStaleSuite`). W4, C4 and C5 have no random test.

A failed run prints its seed. `GMOUNTIE_TORTURE_SEED=<seed>` repeats the same operations, but not the exact timing of the faults, so it can take several tries.

## Known gaps

gMountie does not keep all of this yet. The random test skips the first two. `GMOUNTIE_TORTURE_STRICT=1` turns them on, or only some of them, as in `GMOUNTIE_TORTURE_STRICT=moved,size`:

- **O1, F3, W5: a file that is open while its name changes** (`moved`, and `linked` for files with several hard links). The client knows an open file by its name. When *another* client renames or deletes that name, or when the file has a second hard link, the open file can show old contents or an old size. After a server crash it can be lost: the program gets an error (`ESTALE`, `ENOENT` or an I/O error), and what it wrote since the last `fsync` is gone. `close` reports that.
- **C2: new data at an old size** (`size`). While another client changes a file, a reader can see the new contents cut off at the old length. Size and contents come from separate requests, so this happens without the client cache too, and then more often.
- **F1 with the write cache:** rarely, a client that was cut off for a moment does not notice that the server gave its right to cache writes to another client. It then shows old names for a while, and its unsent changes are set aside instead of applied (`gmountie wal status` lists them).

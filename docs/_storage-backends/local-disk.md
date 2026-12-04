---
title: Local Disk
layout: default
nav_order: 2
---

# Local disk storage

Tusd can store uploads on the local disk in a specific directory. This storage backend is the default if no other configuration flags are supplied. The `-upload-dir` flag specifies the directory that will be used. If this directory does not exist, tusd will create it. For example:

```sh
$ tusd -upload-dir=./uploads
```

When a new upload is created, for example with the upload ID `abcdef123`, tusd creates two files:

- `./uploads/abcdef123` to hold the file content that is uploaded
- `./uploads/abcdef123.info` to hold [meta information about the upload]({{ site.baseurl }}/storage-backends/overview/#storage-format)

## Custom storage location

The locations of the two files mentioned above can be fully customized using the [pre-create hook]({{ site.baseurl }}/advanced-topics/hooks/). The location of the `.info` file is derived from the upload ID, which can be customized by the pre-create hook using the [`ChangeFileInfo.ID` setting]({{ site.baseurl }}/advanced-topics/hooks/#hook-requests-and-responses). Similarly, the location where the file content is saved is by default derived from the upload ID, but can be fully customized using the [`ChangeFileInfo.Storage.Path` setting]({{ site.baseurl }}/advanced-topics/hooks/#hook-requests-and-responses).

For example, if the pre-create hook returns the following hook response, an upload with ID `project-123/abc` is created, the info file is saved at `./uploads/project-123/abc.info`, and the file content is saved at `./uploads/project-123/abc/presentation.pdf`:

```js
{
    "ChangeFileInfo": {
        "ID": "project-123/abc",
        "Storage": {
            "Path": "project-123/abc/presentation.pdf"
        }
    },
}
```

If the defined path is relative, it will be resolved from the directory defined using `-dir`.

## Durability and resume accounting

Besides the data file and the `.info` metadata file, the local disk backend maintains an append-only ledger at `./uploads/<upload-id>.ledger`. Each fully written chunk is recorded as one JSON line containing its sequence number, start offset, length and SHA-256 digest:

```json
{"seq":1,"offset":0,"length":1048576,"sha256":"…"}
```

The ledger is the source of truth for the committed upload offset. A chunk is committed only after its bytes have been written and fsynced to the data file and its digest has been computed; the ledger record is then appended and fsynced. The cursor is the end of the last contiguous ledger record, and the `Upload-Offset` header of the PATCH response reports that cursor as soon as the commit finishes, so a client learns the new position without waiting for a periodic checkpoint.

When an upload is loaded (for a HEAD or PATCH, or after a process restart), the backend reconciles the data file with the ledger:

- Bytes present in the data file beyond the last ledger-confirmed position are treated as unaccounted (for example a chunk that was in flight when the process was killed) and are truncated. A torn final ledger line from a crash while appending is ignored for the same reason.
- Uploads created by older tusd versions without a ledger are adopted once: the existing data file is hashed and recorded as a single confirmed segment, so progress is not discarded on upgrade.
- The `.info` metadata is written atomically via a temporary file and rename. The previous metadata generation is kept as `<upload-id>.info.bak`; if the main `.info` is missing or corrupt, loading falls back to that backup.

The per-upload [file lock]({{ site.baseurl }}/advanced-topics/locks/) serializes PATCH and HEAD requests for the same upload, so at most one patch writes at a time. A PATCH carrying an `Upload-Offset` different from the committed cursor is rejected with `409 Conflict` (`ERR_MISMATCHED_OFFSET`), which prevents a resumed or duplicate patch from overwriting or rewinding an already confirmed segment. Bytes beyond the declared `Upload-Length` are rejected with `413 Request Entity Too Large` (`ERR_UPLOAD_SIZE_EXCEEDED`) and are not committed to the data file or ledger.

The recovery and concurrency guarantees are exercised by the two example tests in `pkg/filestore/ledger_example_test.go`: `TestExampleOne_InterruptedUploadRecovery` (crash/restart, unaccounted tail truncation and byte-exact resume) and `TestExampleTwo_ConcurrentPatchesSingleWriter` (two competing patches, one committed record, no interleaving).

## Issues with NFS and shared folders

Tusd maintains [upload locks]({{ site.baseurl }}/advanced-topics/locks/) on disk to ensure exclusive access to uploads and prevent data corruption. These disk-based locks utilize hard links, which might not be supported by older NFS versions or when a folder is shared in a VM using VirtualBox or Vagrant. In these cases, you might get errors like this:

```
TemporaryErrors (Lockfile created, but doesn't exist)
```

We recommend you to ensure that your file system supports hard links, use a different file system, or use one of tusd's cloud storage backends. If the problem still persists, please open a bug report.

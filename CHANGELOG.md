## Unreleased

## v0.19.1

- `pip install resgen-python` installs `cryptography`, which `resgen` needs to start. Without it, a fresh install failed with "No module named 'cryptography'"

## v0.19.0

- Add `resgen desktop install` and `resgen desktop update`, which install the Resgen desktop app on an Apple Silicon Mac, or update it, from https://downloads.resgen.io/desktop/ (`--url` or `RESGEN_DESKTOP_URL` for another folder). Downloads identify themselves as `resgen-python/<version> (desktop install)`, and an unreachable server gives a one-line error. They check the download's size and SHA-512, refuse while the app is running, and work from an Intel Python under Rosetta. An app installed this way isn't quarantined, so the unsigned app opens without a Gatekeeper warning
- Syncing a directory (`resgen manage sync-datasets`, and the desktop app each
  time it opens a folder) keeps folders added with "Add S3 Folder" and their
  datasets. They aren't in the directory, so sync deleted them as stale.
  Folders from `resgen manage s3` mounts are still removed when unmounted
- `resgen manage start` tells the server which directory and port it serves
  (`RESGEN_LOCAL_DIRECTORY`, `RESGEN_LOCAL_PORT`), so the UI can name the instance
## v0.18.0

- **a3m multiple sequence alignment support**: `resgen manage view` now recognizes `.a3m` files and prompts whether to display them as a pileup or a sequence logo, translating the choice into the appropriate `datatype:reads` or `datatype:sequence_logo` tags
  - Registers the `a3m` filetype (extension `.a3m`) with `sequence_logo` and `reads` datatypes
  - Adds the `sequence-logo` track type and its default position/datatype mappings

## v0.17.0

- **Remote Sync Support**: Add `--remote` flag to `resgen manage sync-datasets` to sync datasets to resgen.io
  - New `--remote` flag enables uploading to resgen.io instead of linking to local Docker container
  - New `--gruser` option to specify the group or user for the project
  - New `--project-name` option to override the default project name (directory basename)
  - Preserves full folder structure when syncing remotely
  - Automatically uploads files and handles index files (.bai, .fai, .tbi)
  - Works with local directories and S3 paths
  - Skips local guest license checks when syncing to resgen.io (server enforces its own limits)
- Fix `resgen manage start` crashing when restarting a container with `--use-aws-creds`: refactored stop logic into internal `_stop()` function that is called correctly during restart
- Add server readiness check to `resgen manage start`: waits up to 60 seconds for `/api/v1/tilesets/` to return HTTP 200 before returning, ensuring the server is fully operational
- Add informative log message when `resgen manage start` finds a container already running
- Add `--runtime` CLI option to all `resgen manage` commands to explicitly select container runtime (docker or finch)
- Add help text to `--platform` option with examples (e.g., linux/amd64, linux/arm64)
- Add `resgen manage s3 ls` as an alias for `resgen manage s3 list`

## v0.16.0

- **S3 Mount Support**: Add `resgen manage s3 add/remove/list` commands to mount S3 paths as folders within local projects
  - S3-mounted data is synced alongside local files when running `resgen manage sync-datasets`
  - Mount configuration stored in `.resgen/mounts.yml`
  - Folder conflict validation prevents mounting to existing local folder names
  - Automatic index file association (`.bai`, `.fai`, `.tbi`) for S3 datasets
- **Direct S3 Sync**: Support syncing directly from S3 paths with `resgen manage sync-datasets s3://bucket/prefix`
  - Project name defaults to the last component of the S3 path
  - All S3 objects under the prefix are synced as datasets with folder hierarchy preserved
- Add PyYAML dependency for S3 mount configuration management
- Extend `add_and_update_local_datasets()` to handle S3 datasets via `add_s3_dataset()`
- Add comprehensive test coverage for S3 mount management and dataset listing

## v0.15.3

- Fix `add_link_dataset()` leaving the `filetype` field empty: inferred filetype is now included in the POST body at creation time so the server records it on the tileset object (ISSUE-001)
- Fix `KeyError` on login when the server response omits `refresh_token`: use `.get("refresh_token")` so the field is returned as `None` rather than raising an exception

## v0.15.2

- `resgen manage open` now opens the browser authenticated (same as `resgen manage view`): connects to the local server, obtains access/refresh tokens, and appends them as `?at=…&rt=…` query parameters to the URL

## v0.15.1

- Fix `resgen manage sync-datasets` ignoring `~/.resgen/license.jwt`: `_resolve_license` now checks `~/.resgen/license.jwt` first (the user's authoritative license), before the stale project-cached copy written by `start`
- Refactor license resolution into a shared `_resolve_license(directory)` helper; remove unused `get_license_text`
- Fix `resgen manage stop` not stopping the container: `start` and `stop` now both use an explicit `--project-name rgc-<hash>` so Docker Compose can match the running project regardless of the working directory
- Fix `resgen manage start` mounting volumes at wrong paths when a relative directory is used: `_start` now resolves the directory to an absolute path before writing the compose file
- Fix `resgen manage sync-datasets` failing with "Unable to login" on a freshly started container: a readiness poll (up to 60 s) now waits for the server to return HTTP 200 before attempting to connect, matching the behaviour of `view` and `pileup`
- Add container ID column to `resgen manage list` output
- Add DEBUG-level logging in `get_license` to trace which license file is loaded and what permissions it resolves to

## v0.15.0

- Add support for [finch](https://github.com/runfinch/finch) as an alternative container runtime in `resgen manage`. The runtime is auto-detected from PATH (docker preferred for backwards compatibility) or can be set explicitly via the `RESGEN_CONTAINER_RUNTIME` environment variable

## v0.14.0

- Save credentials to `<directory>/.resgen/credentials` after the first login prompt for `resgen manage view` and `resgen manage pileup`, so subsequent runs in the same directory don't re-prompt
- `resgen manage pileup` now accepts multiple CSV files; each is opened as a separate view arranged in a grid whose column-to-row ratio approximates the golden ratio
- Each pileup track displays its source filename as a label in the bottom-left corner in dark grey

## v0.13.1

- Add chromsizes and sequence tracks to `resgen manage pileup` view: generates `.fai` index if absent, registers it as `chromsizes-tsv`, and adds `horizontal-chromosome-labels` and `horizontal-sequence` tracks above the pileup track
- Fix 500 on sequence tiles caused by `indexfile` being unset on the FASTA tileset; `indexfile` is now included in the same PATCH as the tags to avoid `TilesetSerializer` clearing tags on a second update
- Degrade gracefully when the dataset limit is reached: chromosome-labels track is skipped but sequence and pileup tracks are still shown

## v0.13.0

- Add `resgen manage pileup` command to align CSV sequences against a reference FASTA and display as a pileup
- Fix `_get_running_containers` to detect containers by name prefix (`rgc-`) rather than image ancestor, preventing port conflicts when multiple image versions are running

## v0.12.2

- Update default datatype for gff files to gene-transcripts

## v0.12.1

- Fix license reading when starting local

## v0.12.0

- Added update command to pull the latest Docker image

## v0.11.0

- Automatically create fasta indexes for .fa files
- Create horizontal-transcripts track for gff files

## v0.9.1

- View private files on S3

## v0.9.0

- View files on S3

## v0.8.0, v0.8.1

- Sequence logo plot and pileups based on csv files

## v0.7.2

- Improve error handling in find_or_create_project

## v0.7.1

- Don't assume project_name is in return from projects list

## v0.7.0

- Sync folders to projects

## v0.5.4

- Added a function for getting a download url for a dataset

## v0.5.3

- Added the --sync-full-path option to sync datasets so that a full
  url can be used as the basis for the sync behavior

## v0.5.2

- Check for projects in another user's namespace before creating

---
title: 'Configuration'
---

## Configuration Explanation

Here's a full explanation on the config file, if you want to have a deep dive on it

### Root config

This is the root json object in the config files

```json
{
    "enabled": false,
    "debug": false,
    "storage_root": "./pb_files",
    "concurrency": 1,
    
    // Subconfigs. See the following sections
    "command": {/* Command config */},
    "server": {/* Server config */},
    "backup": {/* Backup config */},
    "restore": {/* Restore config */},
    "scheduled_backup": {/* Scheduled backup config */},
    "prune": {/* Prune config */},
    "database": {/* Database config */}
}
```

#### enabled

The switch of the plugin. Set to false to disable the plugin

- Type: `bool`
- Default: `false`

#### debug

The debug switch. Set to true to enable debug logging

- Type: `bool`
- Default: `false`

#### storage_root

The root directory for Prime Backup to store all data files

The path is relative to the working directory of MCDR. By default, the root directory will be `/path/to/mcdr_root/pb_files`

- Type: `str`
- Default: `"./pb_files"`

#### concurrency

The maximum concurrency to be used during all task and action executions

Setting the concurrency to a higher value (e.g. `4`) can speed up actions, such as backup creation and restoration,
but it will also consume more CPU during these actions

A value of `0` means using 50% of the CPU

- Type: `int`
- Default: `1`

---

### Command config

```json
{
    "prefix": "!!pb",
    "permission": {
        "root": 0,
        "abort": 1,  
        "back": 2,
        "confirm": 1,
        "database": 4,
        "delete": 2,
        "delete_range": 3,
        "export": 4,
        "list": 1,
        "make": 1,
        "prune": 3,
        "rename": 2,
        "show": 1,
        "tag": 3
    },
    "confirm_time_wait": "1m"
}
```

#### prefix

The prefix of all Prime Backup commands in MCDR. Normally you don't need to change it

- Type: `str`
- Default: `"!!pb"`

#### permission

Minimum required [MCDR permission level](https://mcdreforged.readthedocs.io/en/latest/permission.html) for all subcommands

It's a mapping that maps from string to integer, storing permission level requirements for all subcommands.
If a subcommand is not in the mapping, it will use level 1 as the default permission requirement

For example, in the default config, `"back"` is mapped to `2`, 
which means that the `!!pb back` command requires permission level >= 2 to execute

Specifically, `"root"` refers to the root command, which is usually `!!pb`

- Type: `Dict[str, int]`

#### confirm_time_wait

Some MCDR commands require users to enter `!!pb confirm` to continue.
This config defines the maximum wait time for those commands

When the wait times out, the command will be cancelled

- Type: [`Duration`](#duration)
- Default: `"1m"`

---

### Restore config

Configs for the restore destination and restore strategy

```json
{
    "destination_root": null,
    "create_pre_restore_backup": true,
    "countdown_sec": 10,
    "reuse_unchanged_files": false
}
```

#### destination_root

The destination root directory for restore operations. When set to `null`, [source_root](#source_root) is used

- Type: `Optional[str]`
- Default: `null`

#### create_pre_restore_backup

Whether to create a temporary backup of the current contents of the restore destination before restoring

The backup source is the actual directory that will be overwritten by the restore, rather than always being [`backup.source_root`](#source_root). For an MCDR restore, this is [`restore.destination_root`](#destination_root), or `backup.source_root` when `destination_root` is `null`. For the command line `back` command, this is the path specified by `-s/--source-root`

If the restore destination does not exist, no pre-restore backup is created

- Type: `bool`
- Default: `true`

#### countdown_sec

The duration in seconds of the countdown before stopping the Minecraft server during a restore

- Type: `int`
- Default: `10`

#### reuse_unchanged_files

When enabled, a restore can reuse regular files whose contents already match the selected backup instead of writing them again from backup storage.
Directories, symbolic links, changed files, and files that cannot be reused continue through the normal restore process

This can reduce disk writes and restore time when restoring a large backup over a target that still contains mostly unchanged files.
It provides little benefit when most files have changed, and checking file contents still requires disk reads

Reused files keep their existing inode and may retain filesystem metadata that Prime Backup does not include in backups, such as hard-link relationships, extended attributes, and ACLs.
Prime Backup still restores the permissions, owner, and modification time recorded in the backup.
Enable this option only when reducing restore writes is valuable and retaining such untracked filesystem metadata is acceptable.
It is disabled by default because reuse adds complexity to restore and rollback behavior

- Type: `bool`
- Default: `false`

---

### Server config

Options on how to interact with the Minecraft server

```json
{
    "turn_off_auto_save": true,
    "commands": {
        "save_all_worlds": "save-all flush",
        "auto_save_off": "save-off",
        "auto_save_on": "save-on"
    },
    "saved_world_regex": [
        "Saved the game",
        "Saved the world",
        "System chat: Saved the game"
    ],
    "save_world_max_wait": "10m"
}
```

#### turn_off_auto_save

If the autosave should be turned off before making a backup

Since turning off autosave provides a consistent view of the Minecraft world files, it's suggested to set this option to `true`

- Type: `bool`
- Default: `true`

#### commands

A set of Minecraft commands to be used by Prime Backup. Currently they're only used during backup creation

Timing of what Prime Backup will do during backup creation:

1. Turn off autosave with the command stored in subconfig `auto_save_off`, if config [`turn_off_auto_save`](#turn_off_auto_save) is `true` and `auto_save_off` is a non-empty string
2. Save all worlds with the command stored in subconfig `save_all_worlds`, if `save_all_worlds` is a non-empty string
3. Wait until all worlds are saved, i.e. the server output matches one of the regexes in config [`saved_world_regex`](#saved_world_regex). If `saved_world_regex` is empty, no waiting will be performed
4. Create the backup
5. Turn on autosave with the command stored in subconfig `auto_save_on`, if config [`turn_off_auto_save`](#turn_off_auto_save) is `true` and `auto_save_on` is a non-empty string

#### saved_world_regex

A list of regular expressions for identifying whether the server has already saved the world

!!! note

    The regex patterns will perform a [full match](https://docs.python.org/3/library/re.html#re.fullmatch) check on the server info content

- Type: `List[re.Pattern]`

#### save_world_max_wait

The maximum waiting time before world saving completes during backup creation

- Type: [`Duration`](#duration)
- Default: `"10m"`

---

### Backup config

Configs on how the backup is made

```json
{
    "source_root": "./server",
    "source_root_use_mcdr_working_directory": false,
    "targets": [
        "world"
    ],

    "ignored_files": [],
    "ignore_patterns": [
       "session.lock"
    ],
    "retain_patterns": [],
    "follow_target_symlink": false,
    "reuse_stat_unchanged_file": false,
    "creation_skip_missing_file": false,
    "creation_skip_missing_file_patterns": [
       "**"
    ],
    "mutating_file_patterns": [],

    "chunking_enabled": false,
    "chunking_rules": [
        {
            "algorithm": "fixed_128k",
            "file_size_threshold": 10485760,
            "patterns": [
                "*.log"
            ]
        },
        {
            "algorithm": "fixed_auto",
            "file_size_threshold": 262144,
            "patterns": [
                "*.mca"
            ]
        }
    ],

    "hash_method": "blake3",
    "compress_method": "zstd",
    "compress_threshold": 64,

    "fileset_allocate_lookback_count": 2,
    "pack_auto_compact_threshold": 0.5,
    "pack_maintenance_compact_threshold": 0.8
}
```

#### source_root

The source root directory from which files are read when creating a backup

Usually this should be the same as the server [working_directory](https://mcdreforged.readthedocs.io/en/latest/configuration.html#working-directory) option of MCDR, 
i.e. the `server` directory by default

- Type: `str`
- Default: `"./server"`

#### source_root_use_mcdr_working_directory

If set to `true`, use the server working directory of MCDR as the value of [source_root](#source_root),
and the value of key [source_root](#source_root) in the config will be ignored

- Type: `bool`
- Default: `false`

#### targets

The target files / directories to make backups. They can also be [gitignore flavor](http://git-scm.com/docs/gitignore) patterns 

Usually you need to add the name(s) of your world folder(s) here

For example, for bukkit-like servers that split the world dimensions, you might want to use:

```json
"targets": [
    "world",
    "world_nether",
    "world_the_end"
]
```

Or use this wildcard pattern that matches everything whose name starts with "world" in the [source_root](#source_root) directory

```json
"targets": [
    "world*"
]
```

- Type: `List[str]`

Changelog:

- v1.10.0: Support gitignore flavor patterns

#### ignored_files

!!! warning

    Deprecated since v1.8.0. Use [ignore_patterns](#ignore_patterns) instead

!!! danger

    Files matched by `ignored_files` are also not considered during restore.  
    After the restore, only those files that were backed up will exist in the target folders.  
    Only use this option for useless files.

A list of file / directory names to be ignored during backup

If the name string starts with `*`, then it will ignore files with name ending with specific string, 
e.g. `*.test` makes all files ends with `.test` be ignored, like `a.test`

If the name string ends with `*`, then it will ignore files with name starting with specific string, 
e.g. `temp*`  makes all files starts with `temp` be ignored, like `tempfile`

- Type: `List[str]`

#### ignore_patterns

!!! danger

    Files matched by `ignore_patterns` are also not considered during restore.  
    After the restore, only those files that were backed up will exist in the target folders.  
    Only use this option for useless files.

A list of [gitignore-style](http://git-scm.com/docs/gitignore) pattern strings.
Files or directories matching these patterns will be ignored during backup creation

During backup creation, the root path for pattern matching is [source_root](#source_root).
For example, if `source_root` is `server`, then the pattern `world/trash*.obj` will match `server/world/trash1.obj`

It contains a `session.lock` pattern by default, which matches files named `session.lock` in any location.
It's used to solve the backup failure problem caused by `session.lock` being occupied by the server in Windows OS

- Type: `List[str]`

#### retain_patterns

A list of [gitignore-style](http://git-scm.com/docs/gitignore) pattern strings.
Files or directories matching these patterns will be ignored during backup creation but retained when restoring a backup

Patterns match paths relative to the operation root: [source_root](#source_root) during backup creation and [destination_root](#destination_root) during restore.
For example, `world/trash*.obj` matches `world/trash1.obj` under the corresponding root directory.

This option is recommended for files that do not need to be backed up but should still be kept,
such as large databases used by mods or rendered outputs of web maps

| Option                              | Purpose                                | Ignored on Backup | Retained on Restore |
|-------------------------------------|----------------------------------------|-------------------|---------------------|
| [ignore_patterns](#ignore_patterns) | Ignore & discard unnecessary data      | √                 | ×                   |
| [retain_patterns](#retain_patterns) | Ignore but retain unneeded backup data | √                 | √                   |

- Type: `List[str]`

#### follow_target_symlink

When set to `true`, for [backup targets](#targets) that are symbolic links,
Prime Backup will not only create backups for them,
but also include the link targets of the symbolic links in the backup targets.

For example, in the following symbolic link graph:

```
world --> foo --> bar
^
backup target
```

Prime Backup will save not only the `world` symbolic link, but also the `foo` symbolic link and the final `bar` directory

- Type: `bool`
- Default: `false`

#### reuse_stat_unchanged_file

When enabled, during backup creation, Prime Backup will try to directly reuse files from the previous backup 
whose attributes (size, mtime, mode, etc.) have not changed. No file hash checking will be done on these attributes-unchanged files

Prime Backup will check the following file attributes. Files with the exact same attributes will be considered unchanged:

- File path
- File size
- File mode bits
- File owner's UID and GID
- File modification time (precision: nanoseconds)

If you want the maximum possible backup creation speed, you can try enabling this option.
However, this also introduces the potential risk of incomplete backups

!!! warning

    Please only enable this option after ensuring that the server's operating system and file system are functioning properly and stably. 
    Otherwise, if issues such as system time rollback or abnormal file system metadata occur, some of the files might 
    have their content changed but keep their stat unchanged, and then Prime Backup will create an incomplete backup

!!! tip

    Unless you really need this backup speed boost or the system disk read performance is too low, it is not recommended to enable this option.
    Prime Backup is already fast enough

- Type: `bool`
- Default: `false`

#### creation_skip_missing_file

In certain scenarios, server plugins / mods do not respect the `/save off` command,
and may still delete files when PB is creating a backup.
These missing files can cause the backup operation to fail due to file not found errors

If you want to ignore such "file not found" errors in this scenario, you can enable this option

See also: the [creation_skip_missing_file_patterns](#creation_skip_missing_file_patterns) option,
which controls the scope of files for which "file not found" errors can be ignored

- Type: `bool`
- Default: `false`

#### creation_skip_missing_file_patterns

A list of [gitignore flavor](http://git-scm.com/docs/gitignore) pattern strings
used in combination with [creation_skip_missing_file](#creation_skip_missing_file) option

During backup creation, any "file not found" errors occurring for files matched by this option will be ignored

The default value is `["**"]`, which matches everything. It's suggested to limit it to those volatile files only, e.g. `["trash/*.tmp"]`

- Type: `List[str]`

#### mutating_file_patterns

A list of [gitignore flavor](http://git-scm.com/docs/gitignore) pattern strings.
Files matching these patterns are treated as frequently mutating files during backup creation

For such files, Prime Backup will:

- Skip pre-hash calculation: No hash will be pre-computed for these files before the main backup workflow
- Always copy to a temporary file first: Instead of reading the source file directly, Prime Backup copies it to a temporary location first and then processes the copy. This ensures a stable content snapshot even if the file is being written to concurrently

This option is intended for files that may still change at any time even after the [`/save-off`](#commands) command is issued (e.g. mod databases, log files),
and can speed up the processing of such files during backup creation

!!! note

    This option only affects the strategy Prime Backup uses when processing these files during backup creation; it does not control whether the files are included in the backup.
    Use [ignore_patterns](#ignore_patterns) or [retain_patterns](#retain_patterns) to exclude files from backups entirely

- Type: `List[str]`
- Default: `[]`

#### chunking_enabled

Whether to enable file chunking during backup creation

When enabled, Prime Backup iterates through [chunking_rules](#chunking_rules) in order for each file.
The first rule whose `patterns` match the file path and whose `file_size_threshold` is met will be applied.
If no rule matches, the file is stored as a regular direct blob without chunking

Changing this option only affects files newly stored in future backups.
Existing direct blobs or chunked blobs will not be converted automatically

- Type: `bool`
- Default: `false`

#### chunking_rules

A list of chunking rules evaluated in order when [chunking_enabled](#chunking_enabled) is `true`

For each file, Prime Backup walks through this list and applies the first rule whose `patterns` match the file path and whose `file_size_threshold` is met.
If no rule matches, the file is stored as a regular direct blob

Each rule contains the following fields:

- `algorithm`: The chunking algorithm to use. Available options:

    | Value          | Type          | Description                                                                           |
    |----------------|---------------|---------------------------------------------------------------------------------------|
    | `fastcdc_32k`  | CDC           | avg 32 KiB chunks; good general-purpose choice for locally modified files             |
    | `fastcdc_128k` | CDC           | avg 128 KiB chunks; coarser granularity for very large files                          |
    | `fastcdc_1m`   | CDC           | avg 1 MiB chunks; minimizes per-chunk metadata overhead for extremely large files     |
    | `fixed_4k`     | Fixed         | 4 KiB chunks; aligns with MC region file pages, but causes heavy metadata overhead    |
    | `fixed_32k`    | Fixed         | 32 KiB chunks; intermediate fixed-size option                                         |
    | `fixed_128k`   | Fixed         | 128 KiB chunks; well-suited for append-write files                                    |
    | `fixed_1m`     | Fixed         | 1 MiB chunks; lower metadata overhead for very large append-write files               |
    | `fixed_auto`   | Fixed (alpha) | Adaptive 128 KiB / 4 KiB chunks based on the previous backup's same-path chunk layout |

    CDC algorithms determine chunk boundaries from file content, so local insertions, deletions, or in-place edits leave many chunks unchanged for reuse.
    See [CDC Chunking](chunking/cdc.md) for details

    Fixed-size algorithms split at fixed byte offsets. They are simpler but less adaptive to arbitrary edits.
    See [Fixed-Size Chunking](chunking/fixed_size.md) for details

    !!! warning

        `fixed_auto` is in alpha status and is not recommended for production use. Other fixed-size algorithms (`fixed_4k`, `fixed_32k`, `fixed_128k`, `fixed_1m`) are in beta status along with the rest of the chunking feature.

    !!! note

        CDC algorithms require the optional `pyfastcdc` dependency.
        You can install all optional dependencies with `pip3 install -r requirements.optional.txt`,
        or install `pyfastcdc` manually.
        Fixed-size algorithms have no additional dependencies.

- `file_size_threshold`: The minimum file size in bytes for a file to be eligible for this rule.
  Files smaller than this value will not match this rule, even if their path matches `patterns`

- `patterns`: A list of [gitignore flavor](http://git-scm.com/docs/gitignore) pattern strings,
  matched against file paths relative to [source_root](#source_root)

The default value contains two rules:

- `fixed_128k` fixed-size chunking for `.log` files larger than 10 MiB
- `fixed_auto` chunking for `.mca` files larger than 256 KiB

These default rules do not require optional dependencies

It is recommended to keep the rules narrow and only cover large files that are often modified locally and really need to be backed up

Changing this option only affects files newly stored in future backups.
Existing stored data will not be repartitioned automatically

- Type: `List[ChunkingRule]`

#### hash_method

The algorithm to hash the files. Available options: `"xxh128"`, `"sha256"`, `"blake3"`

| Hash Method                                       | Description                                                                                                                                                       | Speed | cryptographically secure |
|---------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------|--------------------------|
| [`xxh128`](https://github.com/Cyan4973/xxHash)    | An extremely fast, high-quality 128-bit non-cryptographic hash algorithm. Recommended for maximum speed unless you need cryptographic security                  | ★★★★★ | :cross_mark:             |
| [`sha256`](https://en.wikipedia.org/wiki/SHA-2)   | A cryptographically secure and widely used 256-bit hash algorithm. It's slower than xxh128, but the speed can be acceptable on CPUs with hardware acceleration | ★★    | :check_mark:             |
| [`blake3`](https://github.com/BLAKE3-team/BLAKE3) | A cryptographically secure and speedy 256-bit hash algorithm. It's still slower than xxh128, but much faster than sha256                                       | ★★★☆  | :check_mark:             |

- Type: `str`
- Default: `"blake3"`

#### compress_method

The method to compress files stored in a backup

| Compress Method | Description                                                                                                                                                   | Speed | Compress rate |
|-----------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------|-------|---------------|
| `plain`         | No compression, copy the file directly. Can utilize the copy-on-write technique if the file system supports that                                              | ★★★★★ | ☆             |
| `gzip`          | The [gzip](https://docs.python.org/3/library/gzip.html) library based on [zlib](https://www.zlib.net/). The same format as a `.gz` file                       | ★★    | ★★★★          |
| `lzma`          | The [LZMA](https://docs.python.org/3/library/lzma.html) algorithm. The same format as a `.xz` file. Provides the best compression, but the speed is very slow | ☆     | ★★★★★         |
| `zstd`          | The [Zstandard](https://github.com/facebook/zstd) algorithm. A good balance between speed and compression rate. Recommended                                   | ★★★☆  | ★★★★          |
| `lz4`           | The [LZ4](https://github.com/lz4/lz4) algorithm. Faster than Zstandard, and even much faster in decompression, but with a lower compression rate              | ★★★★  | ★★☆           |

!!! warning

    Changing `compress_method` will only affect new files in new backups (i.e., new blobs)

!!! note

    If you want to use `lz4` as the compress method, you need to install the `lz4` python library manually

    ```bash
    pip3 install lz4
    ```

- Type: `str`
- Default: `"zstd"`

#### compress_threshold

For files with a size less than the `compress_threshold`, no compression will be applied. They will be stored in the `plain` format.

!!! warning

    Changing `compress_threshold` will only affect new files in new backups (i.e., new blobs)

- Type: `int`
- Default: `64`

#### fileset_allocate_lookback_count

The number of recent base filesets to check when choosing the base fileset for a new backup

- Type: `int`
- Default: `2`

#### pack_auto_compact_threshold

The live-size threshold for automatic pack file compaction after chunk deletion

When a changed pack file has live data below this ratio, Prime Backup rewrites its live pack entries into new pack files and removes the old pack file

- Type: `float`
- Default: `0.5`

#### pack_maintenance_compact_threshold

The live-size threshold for pack file compaction during database maintenance tasks

- Type: `float`
- Default: `0.8`

---

### Scheduled backup config

Configuration of the scheduled backup feature from Prime Backup

It's for creating a backup periodically and automatically for your server

```json
{
    "enabled": false,
    "interval": "12h",
    "crontab": null,
    "jitter": "10s",
    "reset_timer_on_backup": true,
    "require_online_players": false,
    "require_online_players_blacklist": []
}
```

#### enabled, interval, crontab, jitter

See the [crontab job setting](#crontab-job-setting) section

#### reset_timer_on_backup

If the schedule timer should be reset on each manual backup

This feature is only effective when the job is in interval mode

- Type: `bool`
- Default: `true`

#### require_online_players

If set to `true`, scheduled backups will only run normally when players are present on the server.
If all players logged out, then after the next scheduled backup is created, no more scheduled backup will be created.
Even if that backup attempt fails, subsequent scheduled backups are skipped until a player joins again.

Example timeline:

```mermaid
flowchart LR
    subgraph g1[Players online]
    b1[8:00\ncreated] --> b2
    end

    subgraph g2[No players online]
    b2[9:00\ncreated] --> b3
    b3[10:00\ncreated] --> b4:::disabled
    b4[11:00\nskipped] --> b5:::disabled
    end

    subgraph g3[Players online]
    b5[12:00\nskipped] --> b6
    b6[13:00\ncreated]
    end
    
    classDef disabled fill:#eee,stroke:#aaa,color:gray
```

!!! note

    This feature requires the Prime Backup plugin to be loaded **before the server starts**.
    It's needed so Prime Backup can calculate the online player count correctly

    If the Prime Backup plugin is loaded when the server is already running, 
    the player detection feature will be disabled, as if [require_online_players](#require_online_players) is set to `false`

    Exception: If [MinecraftDataAPI](https://github.com/MCDReforged/MinecraftDataAPI) plugin is present,
    then Prime Backup will utilize its API to query online player dynamically, and the requirement mentioned above no longer exists

!!! note

    The player detection logic might not work in heavily modded servers that behave too differently from vanilla servers

!!! tip

    Since Prime Backup supports file deduplication and highly customizable [prune config](#prune-config),
    having backups even when no player is on the server will not result in excessive space usage

- Type: `bool`
- Default: `false`

#### require_online_players_blacklist

In [require_online_players](#require_online_players), when determining if there are players online, 
the list of regex patterns for player names to be excluded

If you want the server to still be considered as having no players online and thus not perform scheduled backups,
when only certain players are online, you can utilize this option

Example:

```json
"require_online_players_blacklist": [
    "bot_.*",  // Matches any player name starting with "bot_"
    "Steve"    // Matches the player name "Steve"
]
```

!!! note

    The regex patterns will perform [full match](https://docs.python.org/3/library/re.html#re.fullmatch) checks on the player names
   
    Matches are **case-insensitive**

- Type: `List[re.Pattern]`
- Default: `[]`

---

### Prune config

The backup prune feature from Prime Backup enables automatically backup cleanup for the backup storage

```json
{
    "enabled": true,
    "interval": "6h",
    "crontab": null,
    "jitter": "1m",
    "timezone_override": null,
    "regular_backup": {
        "enabled": false,
        "max_amount": 0,
        "max_lifetime": "0s",
        "last": -1,
        "hour": 0,
        "day": 0,
        "week": 0,
        "month": 0,
        "year": 0
    },
    "scheduled_backup": {
        "enabled": false,
        "max_amount": 0,
        "max_lifetime": "0s",
        "last": -1,
        "hour": 0,
        "day": 0,
        "week": 0,
        "month": 0,
        "year": 0
    },
    "temporary_backup": {
        "enabled": true,
        "max_amount": 10,
        "max_lifetime": "30d",
        "last": -1,
        "hour": 0,
        "day": 0,
        "week": 0,
        "month": 0,
        "year": 0
    }
}
```

It contains the following 3 prune settings:

- `regular_backup`: For all non-temporary backups, including scheduled backups retained by `scheduled_backup`
- `scheduled_backup`: For scheduled backups
- `temporary_backup`: For temporary backups, e.g. pre-restore backups

Each prune setting describes the retention policy in detail

Prime Backup uses the following steps to decide what to delete and what to retain:

1. Use [`last`, `hour`, `day`, `week`, `month`, `year`](#last-hour-day-week-month-year),
   based on the [PBS](https://pbs.proxmox.com/docs/prune-simulator/) policy, to filter out backups to be deleted or retained
2. Use `max_amount` and `max_lifetime` to filter out old and expired backups from the retained backups from step 1
3. Collect the to-be-deleted backups from the 2 steps above and delete them one by one

The final prune result will be stored in the log file at `logs/prune.log` within the [storage root](#storage_root)

``` title="prune.log"
Backup #147 at 2023-12-10 21:49:09: keep=True reason=keep last 1
Backup #146 at 2023-12-10 21:36:10: keep=True reason=keep last 2
Backup #145 at 2023-12-10 21:26:25: keep=True reason=keep last 3
Backup #144 at 2023-12-10 21:21:22: keep=False reason=superseded by 145 (hour)
Backup #143 at 2023-12-10 21:16:19: keep=False reason=superseded by 145 (hour)
Backup #142 at 2023-12-10 21:11:14: keep=False reason=superseded by 145 (hour)
Backup #141 at 2023-12-10 21:05:06: keep=False reason=superseded by 145 (hour)
Backup #140 at 2023-12-10 21:00:03: keep=True reason=protected
Backup #139 at 2023-12-10 20:55:01: keep=True reason=keep hour 1
Backup #138 at 2023-12-10 20:49:57: keep=False reason=superseded by 139 (hour)
Backup #137 at 2023-12-10 20:44:53: keep=False reason=superseded by 139 (hour)
Backup #136 at 2023-12-10 20:39:45: keep=False reason=superseded by 139 (hour)
Backup #135 at 2023-12-10 20:34:41: keep=False reason=superseded by 139 (hour)
Backup #128 at 2023-12-10 19:59:06: keep=True reason=keep hour 2
Backup #116 at 2023-12-10 18:56:14: keep=True reason=keep hour 3
Backup #104 at 2023-12-10 17:55:35: keep=False reason=superseded by 116 (day)
Backup #22 at 2023-12-09 23:59:53: keep=True reason=keep day 1
```

#### max_amount

Defines the maximum number of backups to keep, e.g. `10` means to keep a maximum of 10 of the latest backups

Set it to `0` for unlimited

- Type: `int`

#### max_lifetime

Defines the maximum retention duration for all backups. Backups exceeding this duration will be pruned and deleted.

Set it to `0s` for no time limit

- Type: [`Duration`](#duration)

#### last, hour, day, week, month, year

A set of [PBS](https://pbs.proxmox.com/)-style prune options, to describe how backups are deleted/retained

See the [prune simulator](https://pbs.proxmox.com/docs/prune-simulator/) for more explanations on these options

The [prune simulator](https://pbs.proxmox.com/docs/prune-simulator/) can also be used to simulate the retain policy

Notes: Value `0` means no retention on this period; Value `-1` means unlimited backups can be retained on this period, equivalent to setting to a very large value

- Type: `int`

---

#### enabled, interval, crontab, jitter

See the [crontab job setting](#crontab-job-setting) section

#### timezone_override

An optional timezone override during the prune calculation. By default (`null` value), Prime Backup will use the local timezone

Example values: `null`, `"Asia/Shanghai"`, `"US/Eastern"`, `"Europe/Amsterdam"`

- Type: `Optional[str]`
- Default: `null`

---

### Database config

Configurations for the SQLite database, used by Prime Backup

```json
{
    "compact": {
        "enabled": true,
        "interval": null,
        "crontab": "0 7 * * 0",
        "jitter": "1m"
    },
    "backup": {
        "enabled": true,
        "interval": null,
        "crontab": "0 6 * * 0",
        "jitter": "1m",
        "max_amount": 100
    },
    "compact_pack": {
        "enabled": true,
        "interval": null,
        "crontab": "0 5 * * 0",
        "jitter": "1m"
    }
}
```

Subconfig `compact`, `backup` and `compact_pack` describe the crontab jobs on the database and pack files

#### compact

The database compact job

It performs the [VACUUM](https://www.sqlite.org/lang_vacuum.html) command on the database, to compact the database file and free up unused space

#### backup

The database backup job

By default, Prime Backup creates backups for the database in the `db_backup` directory
within the [storage root](#storage_root) periodically, just in case something wrong happens

Database backups are stored with the `.tar.xz` format, and won't take up much space

#### backup.max_amount

The maximum number of database backup files to keep

The backup job will delete old database backup files whose names match `db_backup_YYYYMMDD_HHMMSS.tar.xz`.
It keeps the latest `max_amount` files by the timestamp parsed from the file name.
Set `max_amount` to `0` or a negative value to keep all database backup files

- Type: `int`
- Default: `100`

#### compact_pack

The pack file compaction job

It compacts pack files using [`backup.pack_maintenance_compact_threshold`](#pack_maintenance_compact_threshold) as the live-size threshold

#### enabled, interval, crontab, jitter

See the [crontab job setting](#crontab-job-setting) section

---

## Subconfig types

### crontab job setting

Setting of a crontab job to describe when the job executes. There are 2 valid modes

- interval mode: Execute the job at given time interval. The first execution also has to wait for the given interval
- crontab mode: Execute the job at specific time, described by a crontab string

If the job is enabled, you must choose one of the above modes and set the related config values correctly

```json
// Example
{
    "enabled": true,
    "interval": "1h",
    "crontab": null,
    "jitter": "10s"
}
```

#### enabled

The switch for the job. Set to `true` to enable the crontab job; set to `false` to disable the crontab job

- Type: `bool`

#### interval

Used in interval mode. The time interval between 2 jobs

It should be `null` if the job is not in interval mode

- Type: `Optional[str]`

#### crontab

Used in crontab mode. The crontab string

You can use [https://crontab.guru/](https://crontab.guru/) to create a crontab string

!!! warning

    Prime Backup uses [APScheduler 3.x](https://apscheduler.readthedocs.io/en/3.x/modules/triggers/cron.html#apscheduler.triggers.cron.CronTrigger.from_crontab) to parse crontab strings, which numbers the day-of-week field differently from [standard crontab](https://crontab.guru/crontab.5.html) / [crontab.guru](https://crontab.guru/):
    in APScheduler 3.x, `0` is Monday and `6` is Sunday (`0-6` maps to `mon-sun`), whereas standard crontab uses `0` (and `7`) for Sunday.

    To avoid confusion when copying expressions from crontab.guru, it is recommended to use weekday names such as `mon`, `sun`, or `mon-fri` instead of numbers.

It should be `null` if the job is not in crontab mode

- Type: `Optional[str]`

#### jitter

The random jitter applied to the job execution interval

The actual execution time for the next job will be shifted randomly with `[0, jitter]`

Set it to `"0s"` for no jitter

- Type: `str`

---

## Special value types

### Duration

Describes a time duration length with a string, e.g. `"3s"`, `"15m"`

A Duration consists of two parts: the number, and the time unit.

For the number part, it can be an integer, or a float

For the unit part, see the following table:

| Unit           | Description | Equals to    | Value in seconds |
|----------------|-------------|--------------|------------------|
| `ms`           | millisecond | 0.001 second | 0.001            |
| `s`, `sec`     | second      | 1 second     | 1                |
| `m`, `min`     | minute      | 60 seconds   | 60               |
| `h`, `hour`    | hour        | 60 minutes   | 3600             |
| `d`, `day`     | day         | 24 hours     | 86400            |
| `mon`, `month` | month       | 30 days      | 2592000          |
| `y`, `year`    | year        | 365 days     | 31536000         |

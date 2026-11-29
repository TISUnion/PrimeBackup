---
title: '配置文件'
---

## 配置文件详解

这是对配置文件的完整解释。如果你想深入了解它，那就接着往下看吧

### 根配置

这是配置文件中的根 json 对象

```json
{
    "enabled": false,
    "debug": false,
    "storage_root": "./pb_files",
    "concurrency": 1,
    
    // 子配置。详见以下各节
    "command": {/* 命令配置 */},
    "server": {/* 服务器配置 */},
    "backup": {/* 备份配置 */},
    "restore": {/* 回档配置 */},
    "scheduled_backup": {/* 定时备份配置 */},
    "prune": {/* 清理配置 */},
    "database": {/* 数据库配置 */}
}
```

#### enabled

插件的开关。设置为 `false` 以禁用插件

- 类型：`bool`
- 默认值：`false`

#### debug

调试开关。设置为 `true` 以启用调试日志

- 类型：`bool`
- 默认值：`false`

#### storage_root

Prime Backup 储存各种数据文件所用的根目录

这是一个相对于 MCDR 工作目录的相对路径。默认情况下，根目录将是 `/path/to/mcdr_root/pb_files`

- 类型：`str`
- 默认值：`"./pb_files"`

#### concurrency

在任何任务 / 操作的执行期间使用的最大并发数

将并发数设置为更高的值（例如 `4`）可以加快备份创建和回档等操作的速度，
但这也会让这些操作消耗更多的 CPU

值 `0` 表示使用 50% 的 CPU

- 类型：`int`
- 默认值：`1`

---

### 命令配置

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

MCDR 中，Prime Backup 所有命令的前缀。通常你不需要更改它

- 类型：`str`
- 默认值：`"!!pb"`

#### permission

所有子命令所需的 [MCDR 权限等级](https://mcdreforged.readthedocs.io/en/latest/permission.html) 的最低要求

它是一个从字符串映射到整数的映射表，存储所有子命令的权限等级要求。
如果子命令不在映射表中，将使用 `1` 作为默认的权限等级要求

例如，在默认配置中，`"back"` 被映射到 `2`，
这意味着 `!!pb back` 命令需要权限等级 >=2 才能执行

特别地，`"root"` 指的是根命令，通常即 `!!pb` 命令

- 类型：`Dict[str, int]`

#### confirm_time_wait

有一些命令需要用户输入 `!!pb confirm` 才可继续执行。
这里定义了这些命令的最长等待时间

若等待超时，则命令将被取消执行

- 类型：[`Duration`](#duration)
- 默认值：`"1m"`

---

### 回档配置

与回档目的位置和回档策略相关的配置

```json
{
    "destination_root": null,
    "create_pre_restore_backup": true,
    "countdown_sec": 10,
    "reuse_unchanged_files": false
}
```

#### destination_root

回档操作的目的根目录。设置为 `null` 时，使用 [source_root](#source_root)

- 类型：`Optional[str]`
- 默认值：`null`

#### create_pre_restore_backup

在回档至指定备份前，是否自动备份回档目标目录中的现有内容，并创建一个临时备份

该备份的来源是即将被回档覆盖的实际目录，而非始终使用 [`backup.source_root`](#source_root)。在 MCDR 中回档时，这个目录是 [`restore.destination_root`](#destination_root)；若 `destination_root` 为 `null`，则是 `backup.source_root`。使用命令行 `back` 命令时，则是 `-s/--source-root` 指定的目录

如果回档目标目录不存在，则不会创建回档前备份

- 类型：`bool`
- 默认值：`true`

#### countdown_sec

在回档时，关闭 Minecraft 服务端前执行倒计时的持续秒数

- 类型：`int`
- 默认值：`10`

#### reuse_unchanged_files

启用后，回档时可以复用内容已经与所选备份一致的普通文件，不再从备份存储重新写入这些文件。
目录、符号链接、内容已变化的文件以及无法复用的文件仍按普通流程回档

当大型备份覆盖到一个仍有大量未变化文件的目标位置时，该选项可以减少磁盘写入并缩短回档时间。
如果大多数文件已经变化，则收益有限；检查文件内容仍会产生磁盘读取

被复用的文件会保留原 inode，也可能保留 Prime Backup 未纳入备份的文件系统元数据，例如硬链接关系、扩展属性和 ACL。
Prime Backup 仍会恢复备份中记录的权限、所有者和修改时间。
仅在需要减少回档写入，并且可以接受保留这些未记录元数据时启用该选项。
由于文件复用会增加回档与失败回滚行为的复杂度，此选项默认关闭

- 类型：`bool`
- 默认值：`false`

---

### 服务器配置

与 Minecraft 服务器交互相关的选项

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

是否应在进行备份之前关闭自动保存

由于关闭自动保存可以确保在备份期间，Minecraft 存档文件不会发生变化，因此建议将此选项设置为 `true`

- 类型：`bool`
- 默认值：`true`

#### commands

Prime Backup 使用的 Minecraft 命令的集合。目前它们仅在创建备份期间使用

Prime Backup 在创建备份时的操作时序如下：

1. 若配置 [`turn_off_auto_save`](#turn_off_auto_save) 为 `true` 且子配置 `auto_save_off` 为非空字符串，则使用 `auto_save_off` 存储的命令关闭自动保存
2. 若子配置 `save_all_worlds` 为非空字符串，则使用 `save_all_worlds` 存储的命令，触发服务器保存
3. 若子配置 `saved_world_regex` 非空，则开始等待至世界保存完毕。世界保存完毕指服务器的输出与 [`saved_world_regex`](#saved_world_regex) 的某一个正则表达式成功匹配
4. 创建备份
5. 如果配置 [`turn_off_auto_save`](#turn_off_auto_save) 为 `true` 且子配置 `auto_save_on` 为非空字符串，则使用 `auto_save_on` 存储的命令打开自动保存

#### saved_world_regex

一个正则表达式列表，用于识别服务器是否已保存完成

!!! note

    正则表达式将对服务端消息输出执行 [全串匹配](https://docs.python.org/3/library/re.html#re.fullmatch) 检查

- 类型：`List[re.Pattern]`

#### save_world_max_wait

在创建备份期间，等待世界保存完成的最长等待时间

- 类型：[`Duration`](#duration)
- 默认值：`"10m"`

---

### 备份配置

与创建备份具体细节相关的配置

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

创建备份时读取文件的来源根目录

通常应该是 MCDR 配置中，服务端的 [工作目录](https://mcdreforged.readthedocs.io/zh-cn/latest/configuration.html#working-directory)，
即默认情况下的 `server` 目录

- 类型：`str`
- 默认值：`"./server"`

#### source_root_use_mcdr_working_directory

若设置为 `true`，则使用 MCDR 配置中，服务端的工作目录作为 [source_root](#source_root) 的值。
此时，配置文件中 [source_root](#source_root) 键的值将被忽略

- 类型：`bool`
- 默认值：`false`

#### targets

要备份的目标文件/目录。它们也可以是 [gitignore 风格](http://git-scm.com/docs/gitignore) 的模板串

通常来讲，你需要在这里填写你的存档文件夹的名字

例如，对于像 bukkit 那样把每个维度存在独立的文件夹里的服务器，你可能需要这么配置：

```json
"targets": [
    "world",
    "world_nether",
    "world_the_end"
]
```

也可以用这个使用通配符的模板串，匹配 [source_root](#source_root) 下所有的以 "world" 开头的东西

```json
"targets": [
    "world*"
]
```

- 类型：`List[str]`

更新日志:

- v1.10.0: 支持 gitignore 风格的模板串

#### ignored_files

!!! warning

    于 v1.8.0 弃用。请使用 [ignore_patterns](#ignore_patterns)

!!! danger

    `ignored_files` 匹配的文件在回档时不会被保留。  
    回档后，目标文件夹中只存在已备份的内容。  
    仅对无用数据使用此选项。

在备份时忽略的文件名列表

若文件名字符串以 `*` 开头，则将忽略以指定字符串结尾的文件，
如 `*.test` 表示忽略所有以 `.test` 结尾的文件，如 `a.test`

若文件名字符串以 `*` 结尾，则将忽略以指定字符串开头的文件，
如 `temp*` 表示忽略所有以 `temp` 开头的文件，如 `tempfile`

- 类型：`List[str]`

#### ignore_patterns

!!! danger

    `ignore_patterns` 匹配的文件在回档时不会被保留。  
    回档后，目标文件夹中只存在已备份的内容。  
    仅对无用数据使用此选项。

一个 [gitignore 风格](http://git-scm.com/docs/gitignore) 的模板串列表，
被匹配中的文件 / 文件夹将在创建备份时被忽略

创建备份时，模板串匹配的根路径是 [source_root](#source_root)。
例如，如果 `source_root` 是 `server`，那么模板串 `world/trash*.obj` 将匹配 `server/world/trash1.obj`

默认包含一个 `session.lock` 模板串，用于匹配位于任何位置的，名为 `session.lock` 的文件，
以解决 Windows 下 `session.lock` 被服务端占用导致备份失败的问题

- 类型：`List[str]`

#### retain_patterns

一个 [gitignore 风格](http://git-scm.com/docs/gitignore) 的模板串列表，
被匹配中的文件 / 文件夹将在创建备份时被忽略、在回档时被保留

模板串匹配相对于操作根目录的路径：创建备份时为 [source_root](#source_root)，回档时为 [destination_root](#destination_root)。
例如，模板串 `world/trash*.obj` 会匹配相应根目录下的 `world/trash1.obj`

建议设置为那些无需备份，但仍需保留的文件，
如服务端模组的大体积数据库、网页地图的渲染输出等

| 选项                                  | 用途             | 备份时忽略 | 回档时保留 |
|-------------------------------------|----------------|-------|-------|
| [ignore_patterns](#ignore_patterns) | 忽略 + 抛弃无用的数据   | √     | ×     |
| [retain_patterns](#retain_patterns) | 忽略 + 保留无需备份的数据 | √     | √     |

- 类型：`List[str]`

#### follow_target_symlink

在设为 `true` 时，对于类型为符号链接的 [备份目标](#targets)，
Prime Backup 除了会创建它们的备份外，
还会把符号链接的实际目标包括在备份目标中

例如，对于以下符号链接关系图：

```
world --> foo --> bar
^
备份目标
```

Prime Backup 除了会保存 `world` 这个符号链接外，还会保存 `foo` 符号链接，和最终的 `bar` 文件夹

- 类型：`bool`
- 默认值：`false`

#### reuse_stat_unchanged_file

启用时，在创建备份过程中，Prime Backup 将尝试直接复用上次备份中那些状态未改变的文件。
对于这些未改变统计信息的文件，将直接复用之前备份时储存的旧文件，不再进行文件哈希检查确认

Prime Backup 会检查文件的如下这些信息。下述这些信息完全一致的文件，将被认为无变化：

- 文件路径
- 文件大小
- 文件模式位（mode）
- 文件所有者的 UID、GID
- 文件的修改时间（精度：纳秒）

如果你想获得尽可能快的备份创建速度，可以尝试启用此选项，但这会引入潜在的备份不完整的风险

!!! warning

    请在确保服务端的操作系统和文件系统正常且稳定运行后，再启用此选项。
    否则，如果出现系统时间回退或文件系统元数据异常等问题，可能会造成某些文件的内容变化但 stat 保持不变的情况，
    从而导致 Prime Backup 创建出了一个不完整的备份

!!! tip

    除非你确实需要这一备份速度提升，或者系统磁盘读取性能过低，否则不建议启用此选项。
    Prime Backup 的速度已经足够快了

- 类型：`bool`
- 默认值：`false`

#### creation_skip_missing_file

在某些场景下，服务端的插件 / mod 并不会响应 `/save-off` 命令，
在 PB 创建备份时仍可能执行删除文件的操作。
这些缺失的文件会导致备份操作因找不到文件而失败

若你希望在这种场景下忽略这些“文件不存在”的错误，那么你可以开启该选项

另见：[creation_skip_missing_file_patterns](#creation_skip_missing_file_patterns) 选项，
用于控制允许忽略“文件不存在”错误的文件范围

- 类型：`bool`
- 默认值：`false`

#### creation_skip_missing_file_patterns

一个 [gitignore 风格](http://git-scm.com/docs/gitignore) 的模板串列表，
与 [creation_skip_missing_file](#creation_skip_missing_file) 选项配合使用

在创建备份的过程中，该选项匹配中的文件发生的“文件不存在”错误将被忽略

默认值为 `["**"]`，表示匹配所有文件。建议将其限制为仅针对那些易变的文件，如 `["trash/*.tmp"]`

- 类型：`List[str]`

#### mutating_file_patterns

一个 [gitignore 风格](http://git-scm.com/docs/gitignore) 的模板串列表，
匹配这些模式的文件将在创建备份时被视为“频繁变化文件”

对于此类文件，Prime Backup 将：

- 跳过预计算哈希：在主备份流程开始前，不会对这些文件预先计算哈希值
- 总是先拷贝到临时文件再处理：不直接读取原始文件，而是先将其复制到临时位置，再对临时副本进行处理。这可以保证即使文件正在被并发写入，也能获取到一份稳定的文件内容快照

此选项适用于那些在执行 [`/save-off`](#commands) 命令后，依然随时会发生变化的文件（例如模组数据库、日志文件等），
可加快备份过程中处理这些文件的速度

!!! note

    此选项仅影响 Prime Backup 创建备份时处理这些文件的策略，不控制文件是否被纳入备份。
    若想将某文件完全排除在备份之外，请使用 [ignore_patterns](#ignore_patterns) 或 [retain_patterns](#retain_patterns)

- 类型：`List[str]`
- 默认值：`[]`

#### chunking_enabled

是否在创建备份时，对文件启用分块存储

启用时，Prime Backup 会对每个文件依次遍历 [chunking_rules](#chunking_rules) 中的规则，
并将第一条匹配的规则所指定的算法应用于该文件。
若没有任何规则匹配，该文件将以常规直存数据对象（direct blob）的方式储存，不进行分块

修改此选项只会影响后续备份中新写入的文件。
已存在的直存数据对象（direct blob）或分块数据对象（chunked blob）不会被自动转换

- 类型：`bool`
- 默认值：`false`

#### chunking_rules

分块规则列表，在 [chunking_enabled](#chunking_enabled) 为 `true` 时，按顺序逐条匹配

对于每个文件，Prime Backup 会依次遍历该列表，将第一条 `patterns` 匹配文件路径、
且文件大小达到 `file_size_threshold` 的规则应用于该文件。
若无规则匹配，文件将以常规直存数据对象（direct blob）的方式储存

每条规则包含以下字段：

- `algorithm`：分块时使用的算法。可用选项：

    | 值             | 类型              | 描述                                                                   |
    |----------------|-------------------|------------------------------------------------------------------------|
    | `fastcdc_32k`  | CDC               | 平均 32 KiB 的数据块；适合局部修改文件的通用选项                       |
    | `fastcdc_128k` | CDC               | 平均 128 KiB 的数据块；粒度更粗，适合超大型文件                        |
    | `fastcdc_1m`   | CDC               | 平均 1 MiB 的数据块；减少极大型文件中每个数据块的元数据开销            |
    | `fixed_4k`     | 固定大小          | 4 KiB 数据块；与 MC region 文件的页边界对齐，但元数据开销极大          |
    | `fixed_32k`    | 固定大小          | 32 KiB 数据块；中等粒度的固定大小选项                                  |
    | `fixed_128k`   | 固定大小          | 128 KiB 数据块；适合追加写入为主的文件                                 |
    | `fixed_1m`     | 固定大小          | 1 MiB 数据块；降低超大型追加写文件的元数据开销                         |
    | `fixed_auto`   | 固定大小（alpha） | 基于上一次备份中同路径文件的分块布局，在 128 KiB 与 4 KiB 粒度间自适应 |

    CDC 算法根据文件内容确定数据块边界，因此局部插入、删除或原地修改后，许多未变化的内容仍可能被切分成相同的数据块并复用。
    详见 [CDC 分块](chunking/cdc.zh.md)

    固定大小算法按固定字节偏移切分文件，实现更简单，但对任意编辑的适应性较弱。
    详见 [固定大小分块](chunking/fixed_size.zh.md)

    !!! warning

        `fixed_auto` 处于 alpha 阶段，不建议在生产环境中使用。其他固定大小算法（`fixed_4k`、`fixed_32k`、`fixed_128k`、`fixed_1m`）与文件分块功能的其余部分同为 beta 阶段

    !!! note

        CDC 算法需要可选依赖 `pyfastcdc`。
        你可以通过 `pip3 install -r requirements.optional.txt` 安装全部可选依赖，
        或者单独安装 `pyfastcdc`。
        固定大小算法无需任何额外依赖

- `file_size_threshold`：文件参与本规则所需达到的最小大小，单位为字节。
  小于此值的文件不会匹配本规则，即使其路径匹配了 `patterns`

- `patterns`：一个 [gitignore 风格](http://git-scm.com/docs/gitignore) 的模板串列表，
  匹配对象是相对于 [source_root](#source_root) 的文件路径

默认值中包含两条规则：

- 对大于 10 MiB 的 `.log` 文件启用 `fixed_128k` 固定大小分块
- 对大于 256 KiB 的 `.mca` 文件启用 `fixed_auto` 分块

这些默认规则不需要任何可选依赖

建议将规则控制得尽量精确，只包含那些体积大、经常发生局部修改、且确实需要备份的文件

修改此选项只会影响后续备份中新写入的文件。
已入库的数据不会被自动重新切分

- 类型：`List[ChunkingRule]`

#### hash_method

对文件进行哈希时所使用的算法。可用选项：`"xxh128"`、`"sha256"`、`"blake3"`

| 哈希算法                                              | 描述                                                        | 速度    | 密码学安全性       |
|---------------------------------------------------|-----------------------------------------------------------|-------|--------------|
| [`xxh128`](https://github.com/Cyan4973/xxHash)    | 一种极快的、高质量的 128 位哈希算法，不提供密码学安全性。推荐使用，除非你想要理论上的极端安全         | ★★★★★ | :cross_mark: |
| [`sha256`](https://en.wikipedia.org/wiki/SHA-2)   | 一种广泛使用的、密码学安全的 256 位哈希算法。它比 xxh128 慢，但如果 CPU 带硬件加速的话也不会太慢 | ★★    | :check_mark: |
| [`blake3`](https://github.com/BLAKE3-team/BLAKE3) | 一种高效的、密码学安全的哈希算法。比 sha256 快很多，但是依然比 xxh128 慢              | ★★★☆  | :check_mark: |

- 类型：`str`
- 默认值：`"blake3"`

#### compress_method

在储存备份中的文件时，所使用的压缩方法

| 压缩方法    | 描述                                                                                                    | 速度    | 压缩率   |
|---------|-------------------------------------------------------------------------------------------------------|-------|-------|
| `plain` | 无压缩，直接复制。若文件系统支持，将使用写时复制技术进行文件复制                                                                      | ★★★★★ | ☆     |
| `gzip`  | 基于 [zlib](https://www.zlib.net/) 的 [gzip](https://docs.python.org/3/library/gzip.html) 库。`.gz` 文件同款格式 | ★★    | ★★★★  |
| `lzma`  | [LZMA](https://docs.python.org/3/library/lzma.html) 算法。`.xz` 文件同款格式。提供最佳的压缩率，但是速度非常慢                  | ☆     | ★★★★★ |
| `zstd`  | [Zstandard](https://github.com/facebook/zstd) 算法。一个优秀的压缩算法，在速度和压缩率间取得了较好的平衡。推荐使用                      | ★★★☆  | ★★★★  |
| `lz4`   | [LZ4](https://github.com/lz4/lz4) 算法。比 Zstandard 快，解压速度非常快，但是压缩率相对较低                                  | ★★★★  | ★★☆   |

!!! warning

    更改 `compress_method` 只会影响新备份中的新文件（即新的数据对象）

!!! note

    如果你想使用 `lz4` 作为压缩方法，你需要手动安装 `lz4` Python 库

    ```bash
    pip3 install lz4
    ```

- 类型：`str`
- 默认值：`"zstd"`

#### compress_threshold

对于大小小于 `compress_threshold` 的文件，不启用压缩。它们将以 `plain` 格式存储

!!! warning

    更改 `compress_threshold` 只会影响新备份中的新文件（即新的数据对象）

- 类型：`int`
- 默认值：`64`

#### fileset_allocate_lookback_count

为新备份选择基础文件集时，检查最近多少个基础文件集

- 类型：`int`
- 默认值：`2`

#### pack_auto_compact_threshold

自动整理打包文件时使用的存活数据阈值，当存活数据低于此比例时触发整理

当被修改的打包文件中的存活数据低于此比例时，Prime Backup 会将其中的存活打包条目重写到新的打包文件，并删除旧打包文件

- 类型：`float`
- 默认值：`0.5`

#### pack_maintenance_compact_threshold

执行数据库维护任务时整理打包文件使用的存活数据阈值

- 类型：`float`
- 默认值：`0.8`

---

### 定时备份配置

定时备份功能的配置

该功能会定期为服务器自动创建备份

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

见 [定时作业配置](#定时作业配置) 小节

#### reset_timer_on_backup

是否在每次手动备份时重置计划定时器

该功能仅在定时备份作业使用间隔模式时才有效

- 类型：`bool`
- 默认值：`true`

#### require_online_players

若设为 `true`，则只有在服务器中存在玩家时，才正常进行定时备份。
如果所有玩家均已离线，则在下一次定时备份完成后，之后的定时备份都会被跳过。
也就是说，Prime Backup 在没有玩家在线时，只会触发一次定时备份。
即使这次备份失败，只要仍然没有玩家上线，后续的定时备份也会被跳过。

时间线举例：

```mermaid
flowchart LR
    subgraph g1[有玩家在线]
    b1[8:00\n备份创建] --> b2
    end

    subgraph g2[无玩家在线]
    b2[9:00\n备份创建] --> b3
    b3[10:00\n备份创建] --> b4:::disabled
    b4[11:00\n备份跳过] --> b5:::disabled
    end

    subgraph g3[有玩家在线]
    b5[12:00\n备份跳过] --> b6
    b6[13:00\n备份创建]
    end
    
    classDef disabled fill:#eee,stroke:#aaa,color:gray
```

!!! note

    该功能需要 Prime Backup 插件在 **服务器启动前** 就被加载。
    这是必需的，以便 Prime Backup 能够正确计算在线玩家数量

    如果 Prime Backup 插件是在服务器运行过程中被加载的，
    玩家检测功能将被禁用，就如同 [require_online_players](#require_online_players) 被设置为了 `false` 一样。

    特例：如果存在 [MinecraftDataAPI](https://github.com/MCDReforged/MinecraftDataAPI) 插件，
    那么 Prime Backup 将利用其 API 动态地查询在线玩家，此时上述需求将不再存在

!!! note

    对于那些行为表现过于不原版的服务器，Prime Backup 的玩家在线计算逻辑可能无法正常工作

!!! tip

    由于 Prime Backup 支持文件去重和高可自定义的 [清理配置](#清理配置) 功能，
    即使在玩家不在线也照常进行定时备份，也不会占用过多的磁盘空间

- 类型：`bool`
- 默认值：`false`

#### require_online_players_blacklist

在 [require_online_players](#require_online_players) 判断是否存在玩家在线时，
排除的玩家名正则表达式列表

如果你希望服务器中只有某些玩家在线的时候，也视作服务器中不存在玩家，
不进行定时备份，则可以使用该选项

配置举例：

```json
"require_online_players_blacklist": [
    "bot_.*",  // 匹配所有以 "bot_" 为前缀的玩家名
    "Steve"    // 匹配 "Steve" 这个玩家名
]
```

!!! note

    列表中的正则表达式将对玩家名执行 [全串匹配](https://docs.python.org/3/library/re.html#re.fullmatch) 检查

    匹配时 **忽略大小写**

- 类型：`List[re.Pattern]`
- 默认值：`[]`

---

### 清理配置

Prime Backup 的备份清理功能可用于自动清理过时备份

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

它包含如下三种清理设置：

- `regular_backup`：针对所有非临时备份，包括 `scheduled_backup` 保留的非临时定时备份
- `scheduled_backup`：针对定时备份
- `temporary_backup`：针对临时备份，如回档前的备份

每种清理设置都详细描述了存档的保留策略

Prime Backup 会执行以下步骤来决定删除/保留哪些备份

1. 使用 [`last`, `hour`, `day`, `week`, `month`, `year`](#last-hour-day-week-month-year)，
   基于 [PBS](https://pbs.proxmox.com/docs/prune-simulator/) 保留策略，筛选出要删除/保留的备份
2. 使用 `max_amount`、`max_lifetime` 这两条规则，在第一步保留的那些备份里，筛出那些旧的和过期的备份
3. 收集上述两次筛选过程中，找到的那些需要删除的备份，并逐个进行删除

删除备份相关的决策结果会以日志形式储存在 [数据根目录](#storage_root) 的 `logs/prune.log` 文件里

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

定义要保留的最大备份数量，例如 `10` 表示最多保留最新的 10 个备份

设置为 `0` 表示无限制

- 类型：`int`

#### max_lifetime

定义所有备份的最大保存时长。超出给定时长的备份将被清理

设置为 `0s` 表示无时长限制

- 类型：[`Duration`](#duration)

#### last, hour, day, week, month, year

一组 [PBS](https://pbs.proxmox.com/) 风格的清理选项，用于描述备份的删除/保留方式

查看 [清理模拟器](https://pbs.proxmox.com/docs/prune-simulator/) 了解这些选项的更多解释

[清理模拟器](https://pbs.proxmox.com/docs/prune-simulator/) 也可用于模拟备份的保留策略

注意：值 `0` 表示不为该区间保留任何备份；值 `-1` 表示该区间可以保留无限多的备份，与设为极大值等价

- 类型：`int`

---

#### enabled, interval, crontab, jitter

见 [定时作业配置](#定时作业配置) 小节

#### timezone_override

在备份清理时所使用的时区。默认情况下（使用 `null` 值），Prime Backup 将使用本地时区

例子：`null`, `"Asia/Shanghai"`, `"US/Eastern"`, `"Europe/Amsterdam"`

- 类型：`Optional[str]`
- 默认值：`null`

---

### 数据库配置

Prime Backup 所使用的 SQLite 数据库的相关配置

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

子配置 `compact`、`backup` 和 `compact_pack` 描述了与数据库和打包文件相关的定时作业

#### compact

SQLite 数据库整理作业

它对数据库执行 [VACUUM](https://www.sqlite.org/lang_vacuum.html) 命令，以整理数据库文件并释放未使用的空间

#### backup

数据库备份作业

默认情况下，Prime Backup 会定期在 [数据根目录](#storage_root) 内的 
`db_backup` 目录中创建数据库备份，以防数据库文件损坏而导致无法访问备份

数据库备份将以 `.tar.xz` 格式存储，不会占用太多空间

#### backup.max_amount

要保留的数据库备份文件数量上限

数据库备份作业会清理文件名匹配 `db_backup_YYYYMMDD_HHMMSS.tar.xz` 的旧数据库备份文件。
它会根据文件名中解析出的时间保留最新的 `max_amount` 个文件。
将 `max_amount` 设置为 `0` 或负数表示保留全部数据库备份文件

- 类型：`int`
- 默认值：`100`

#### compact_pack

打包文件整理作业

它会使用 [`backup.pack_maintenance_compact_threshold`](#pack_maintenance_compact_threshold) 作为存活数据阈值整理打包文件

#### enabled, interval, crontab, jitter

见 [定时作业配置](#定时作业配置) 小节

--- 

## 子配置项说明

### 定时作业配置

一个定时作业相关的配置，用于描述该作业会在什么时候执行。有两种模式：

- 间隔模式：按给定的时间间隔执行作业。第一次执行也要等待给定的间隔
- 定时模式：在特定时间执行作业，由 crontab 字符串描述

若作业被启用，你必须选择上述模式之一，并正确设置相关配置值

```json
// 例子
{
    "enabled": true,
    "interval": "1h",
    "crontab": null,
    "jitter": "10s"
}
```

#### enabled

作业的开关。设为 `true` 以启用该作业，设为 `false` 以禁用该定时作业

- 类型：`bool`

#### interval

在间隔模式中使用。两次任务之间的时间间隔

若作业未使用间隔模式，其值应为 `null`

- 类型：`Optional[str]`

#### crontab

在定时模式中使用。描述定时计划的一个 crontab 字符串

你可以使用 [https://crontab.guru/](https://crontab.guru/) 来创建一个 crontab 字符串

!!! warning

    Prime Backup 使用 [APScheduler 3.x](https://apscheduler.readthedocs.io/en/3.x/modules/triggers/cron.html#apscheduler.triggers.cron.CronTrigger.from_crontab) 解析 crontab 字符串，其星期字段的数字编号与[标准 crontab](https://crontab.guru/crontab.5.html) / [crontab.guru](https://crontab.guru/) 不同：
    在 APScheduler 3.x 中，`0` 表示周一、`6` 表示周日（`0-6` 对应 `mon-sun`），而标准 crontab 使用 `0`（及 `7`）表示周日。

    从 crontab.guru 复制表达式时，建议优先使用 `mon`、`sun`、`mon-fri` 等英文缩写来指定星期，以避免歧义。

若作业未使用定时模式，其值应为 `null`

- 类型：`Optional[str]`

#### jitter

作业执行间隔的随机抖动量

下一个任务的实际执行时间，将在范围 `[0, jitter]` 内进行随机偏移

设置为 `"0s"` 表示无抖动

- 类型：`str`

---

## 特殊的值类型

### Duration

以字符串表示的时间长度，如：`"3s"`、`"15m"`

Duration 由两部分组成：数字和时间单位。

数字部分可以是整数或浮点数

对于单位部分，参见下表：

| 单位             | 描述 | 等价于     | 秒数       |
|----------------|----|---------|----------|
| `ms`           | 毫秒 | 0.001 秒 | 0.001    |
| `s`, `sec`     | 秒  | 1 秒     | 1        |
| `m`, `min`     | 分钟 | 60 秒    | 60       |
| `h`, `hour`    | 小时 | 60 分钟   | 3600     |
| `d`, `day`     | 天  | 24 小时   | 86400    |
| `mon`, `month` | 月  | 30 天    | 2592000  |
| `y`, `year`    | 年  | 365 天   | 31536000 |

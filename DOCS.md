# BlobFS 设计文档

BlobFS 是一个本地嵌入式对象存储库。核心目标是用简单的 Go 代码实现内容寻址、去重、可恢复 metadata、append-only 数据文件、显式目录和可控 GC，metadata log 直接内建于本地目录。

## 设计目标

- 数据内容按 chunk 做 CAS 存储，读路径校验 chunk hash。
- 文件系统 metadata 与物理数据分离，数据准备后集中提交元数据；达到阈值的写入会同步执行 checkpoint。
- 单次写入的 chunks 聚合到 append-only segment；不同 Put 独立封存 segment。
- 数据生命周期由 metadata tombstone、GC 和 compaction 管理。
- 目录操作采用 metadata-only rename 和 detach 语义。
- 恢复和观测通过 Go API 提供。

## 源码职责

| 范围 | 文件 |
|---|---|
| Store 生命周期、资源与后台任务 | [store.go](./store.go) |
| 进程锁与旧锁清理 | [lock.go](./lock.go)、[lock_linux.go](./lock_linux.go) |
| 元数据记录、WAL、SUPER 与迁移调度 | [metadata.go](./metadata.go) |
| 事务提交、checkpoint 调度与日志换代 | [store_meta.go](./store_meta.go) |
| checkpoint 分片编解码、校验与发布 | [checkpoint.go](./checkpoint.go) |
| 命名空间解析与对象元数据操作 | [store_obj.go](./store_obj.go) |
| 对象键分页与宽目录索引 | [object_keys.go](./object_keys.go)、[dir_index.go](./dir_index.go) |
| 内容准备/提交、分块与 segment 编码 | [store_io.go](./store_io.go)、[chunker.go](./chunker.go)、[segment.go](./segment.go) |
| 快照读取、租约与回收 | [reader.go](./reader.go)、[lease.go](./lease.go)、[gc.go](./gc.go) |
| VFS 命名空间与元数据操作 | [vfs.go](./vfs.go) |
| VFS 句柄、共享内容与会话生命周期 | [vfs_file.go](./vfs_file.go)、[vfs_state.go](./vfs_state.go) |
| 租户 io/fs 适配 | [tenantfs.go](./tenantfs.go) |
| 快照遍历与文件清理 | [walk.go](./walk.go)、[cleanup.go](./cleanup.go) |
| 完整性校验、影响分析、诊断与恢复 | [check.go](./check.go)、[degradation.go](./degradation.go)、[recovery.go](./recovery.go) |
| 冻结的 v1 记录与 v1 → v2 迁移 | [v1_store_meta.go](./v1_store_meta.go) |

## 核心模型

```text
tenant/path
  -> inode
  -> manifest
  -> manifest chunk refs
  -> chunk metadata
  -> segment record
  -> compressed payload
```

主要记录：

- `tenant`: tenant id 到 root inode 的映射。
- `inode`: 文件或目录记录，包含父 inode、名称、大小、manifest、mode、mtime、generation 等。
- `dir_entry`: 目录 inode 到子名称和子 inode 的索引。
- `manifest`: 文件内容快照，保存 chunk refs 和文件 hash。
- `chunk`: CAS chunk 元数据，保存 segment 位置、大小、refcount、状态和校验信息。
- `segment`: 物理 segment 文件元数据，保存路径、写入偏移、状态和时间戳。

状态集合：

```text
inode:    ACTIVE, DEGRADED, DELETED
manifest: ACTIVE, DEGRADED, DELETED
chunk:    ACTIVE, GARBAGE_CANDIDATE, MISSING, DELETED
segment:  SEALED, COMPACTING, MISSING, DELETED
```

## 存储布局

```text
base/
  meta/
    LOCK/owner             # Linux 原生后端，其他后端使用普通 LOCK 文件
    SUPER0
    SUPER1
    CLEAN_SHUTDOWN
    checkpoint/
      manifest.json
      meta.json
      tenants.jsonl
      inodes/00.jsonl
      dir_entries/00.jsonl
      manifests/00.jsonl
      chunks/00.jsonl
      segments/00.jsonl
    checkpoint_next/       # 仅在写入或恢复候选快照时存在
    txlog/
      000001.log
      000002.log
  data/
    segments/
      0000/
        0000/
          0000000000000001.blob
    staging/
      sessions/
```

segment 序号决定两级目录位置：每个二级目录容纳 1024 个文件，每个一级目录包含 1024 个二级目录，一级目录随序号递增。segment 文件按 record 追加写入，内容更新写入新 segment。staging 目录用于临时 segment 和 VFS write session。

## Chunk 与 Segment

写入流经过 FastCDC-style 内容定义切分，大小由 Chunking 配置控制。

chunk id 由 SHA-256 计算：

```text
DedupScopeTenant: sha256(tenant_id || NUL || bytes)
DedupScopeGlobal: sha256(bytes)
```

segment record 内容：

```text
record_magic
record_version
record_type
chunk_id
raw_size
stored_size
compression
checksum_crc32c
payload_length
payload
```

payload 使用 zstd 压缩。读取 chunk 时校验 record header、payload length、CRC32C、解压后大小和 CAS chunk hash；校验通过后返回数据，校验失败会报告读取错误。

## Metadata 持久化

metadata 使用 checkpoint + append-only txlog：

```text
checkpoint/{manifest.json,meta.json,tenants.jsonl,<group>/*.jsonl}
txlog/<active-generation>.log
SUPER0 / SUPER1
```

事务提交顺序：

```text
write txlog frame
fsync txlog
apply in-memory metadata
update SUPER transaction position/log generation
```

txlog frame 包含 magic、payload size、CRC 和 JSON transaction，读写共用 64 MiB payload 上限，超限写入返回 `ErrTooLarge`。回放检查事务连续性，恢复结果至少覆盖有效 SUPER 声明的事务位置。完整 frame CRC 或结构错误返回 `ErrCorrupt`；残缺尾部恢复到最后完整 frame，开放写入前截断并同步日志，再将句柄定位到新尾部。`Health` / `Diagnose` 保留本次断尾恢复告警。

WAL 回放实际应用的事务计入下一次 checkpoint，涵盖多次短周期重启。提交时检查累计计数，日志换代完成后清零。

当前 metadata 格式为 v2。checkpoint 保存六类记录，五个大表最多各分 256 个 JSON Lines 文件，租户表单独保存。每个打开的分片使用标准库默认的 4 KiB 有界缓冲，通过 json.Encoder 写入；Flush、文件 Sync、Close 完成后，才写入最后的 `manifest.json`。加载直接解码为各类记录，校验各分组 Count、文件完整性及记录键唯一性，租户根 inode 按 uint64 解码。

checkpoint 发布顺序：

```text
写入并同步 checkpoint_next 全部文件
同步分片目录、checkpoint_next 和 meta 目录
移除旧 checkpoint，将完整候选 rename 为 checkpoint
同步 meta 目录
创建并同步新 txlog，同步 txlog 目录
原子更新 SUPER，文件和父目录均同步
关闭并移除旧 txlog
```

候选未完整持久化时保留当前 checkpoint。发布失败保留可恢复目录；再次保存前先完成已有完整候选的发布。打开时完整解析候选后再替换当前快照，部分候选由当前快照和日志恢复。候选快照读取遇到权限或设备 I/O 错误时保留文件并返回原错误。快照缺失且日志无法连续重建时返回错误，恢复失败不执行 staging/orphan 清理。文件系统后端应支持同一文件系统内的原子 Rename、文件 Sync 和目录 Sync。

WAL 写入/Sync 失败会禁止后续元数据写入和 checkpoint；活动日志指针切换结果不确定时也如此。`Health` 显示 READ_ONLY，已提交的内存快照仍可读，`Close` 释放资源并返回原错误，保留日志供重开回放。指针切换前的 checkpoint 失败可继续使用原活动日志。

事务可能已提交但随后 SUPER/checkpoint 维护失败，因此写入返回错误不等于回滚。进入 WAL 提交后，Put 和 GC 保留可能被日志引用的 segment；调用方重开并查询对象确认结果。发布前的校验、输入或数据准备失败会清理未提交文件，清理错误随原错误返回。

checkpoint compaction 清理已完成生命周期的 deleted 记录，并裁剪 GC recent history。引用计数告警使用元数据锁统一保护且数量有界，checkpoint 不自动清除，调用方通过 `ClearRefCountWarnings` 显式清理。`SUPER0/SUPER1.format_version` 仍是版本真源；v1 类型和迁移保存在冻结的 `v1_store_meta.go`。

## 写入流程

```text
1. 校验 context、tenant、path、reader 和配置限制
2. 流式切分 chunk，计算 file hash 和 chunk hash
3. 已存在且可读的 chunk 会被 pin 后复用
4. 新 chunk 写入 staging segment
5. staging segment fsync 后 rename 到 data/segments
6. metadata 事务校验命名空间、写入条件和复用 chunk 可读性
7. 提交 segment、chunk、manifest、inode、dir_entry
8. 达到阈值后 checkpoint
```

写入顺序约束：

```text
payload durable -> segment visible -> metadata durable -> inode visible
```

Put 按路径创建或替换对象；RepairObject 可校验 BaseGeneration；VFS 内容提交按稳定 inode 校验目录可达性和 ContentGeneration。写入的错误与提交结果按前述 WAL 语义处理；提交结果不确定时保留数据供恢复。

## 读取流程

`OpenObject` 会在打开时复制 manifest/chunk/segment 快照，并 pin 对应 segment，保证 reader 生命周期内的 segment 保持可读。`ObjectReader` 顺序读优先命中当前或下一个 chunk，随机 seek 使用二分定位 chunk。

读取流程：

```text
resolve inode
load manifest refs
validate chunk and segment state
pin segments
read segment payload
verify CRC, size, chunk hash
return bytes
```

`OpenRange` 使用相同快照语义，只限制 reader 的 logical range。`ObjectReader.Info` 返回打开时的元数据，并为每次调用复制用户 Options。

## 目录与 VFS

BlobFS 的目录是显式 inode 和 dentry，父目录由 `Mkdir` / `MkdirAll` 创建。新目录使用传入权限，零值使用 0755；MkdirAll 保留已有目录权限。写入 `a/b.txt` 前先创建 `a`。目录句柄持有打开时的属性和条目快照，根目录列表使用各租户根的实际权限和时间。

`*Store` 实现 `afero.Fs`，路径格式为：

```text
tenant_id/path/to/file
```

`TenantFS(tenantID)` 返回以 tenant 为根、共享实时 VFS 内容的只读 `io/fs.FS`。

普通文件句柄按 inode 共享内容，每个句柄独立保存访问模式、offset 和 context。新文件在 Create/O_CREATE 返回成功前提交有效的空版本，Open、Stat 和新打开的目录列表立即可见；O_CREATE|O_EXCL 原子检查并占有名字。

首次可写打开将已提交内容复制到共享 staging session，O_TRUNC 直接清空共享内容。其他句柄复用该状态，后续读取及 Stat 立即看到 Write/Append/Truncate 的结果。Append 在文件锁内为 Write 选择 EOF，打开时 offset 为 0；Truncate 保持 offset。访问权限由 O_RDONLY/O_WRONLY/O_RDWR 决定。

`MaxOpenWriteSessions` 按共享可写会话计数，同一 inode 多个句柄占一个名额。共享内容和名额保留到最后一个引用关闭。`OpenFileContext` 的 context 用于打开阶段的内容复制及该句柄的后续提交。

文件或父目录 Rename 保留 inode 身份，句柄按当前归属提交。脏文件 Rename 先提交内容，再原子替换目录项；同步失败保留目标。目录 Rename 只修改目录 inode 与目录项，子树结构保持不变。

Remove/RemoveAll/DeleteTenant 解除名字或子树关联，物理内容由 GC 回收。已打开的内容继续绑定原 inode。解除关联后，可写句柄的 Sync 或提交待写内容的 Close 返回不存在。Name() 保留打开时的名称。

ObjectReader 保持已提交版本的不可变快照，StatObject 报告已提交元数据。Put/RepairObject 遇到 clean 的活跃 VFS 状态时同步更新其内容来源；遇到 dirty 状态时返回 ErrConflict，调用方可在 VFS Sync 成功后重试。Chmod、Options 等元数据修改由内容提交保留。

Sync 保持句柄打开，提交前的可恢复错误可重试。WAL 已同步且内存已应用后，即使 SUPER/checkpoint 维护失败，也推进共享内容版本并返回维护错误。可写句柄 Close 仅在共享内容有待写数据时尝试提交，随后终止该句柄。最后一个引用负责 staging 清理、pin 和名额释放，错误合并返回。应用使用文件 Sync/Close 持久化内容；Store.Close 强制关闭剩余句柄，未同步内容回到最近已提交版本。

## 删除、GC 与 Compaction

删除先更新 metadata，物理数据由 GC 在后续周期回收：

```text
inode -> DELETED
manifest refcount--
chunk refcount--
```

GC 流程：

```text
1. 标记 GC 可回收 inode
2. 根据 active manifest 统计 live chunk
3. 未引用 chunk 进入 GARBAGE_CANDIDATE
4. 达到确认轮数后 chunk -> DELETED
5. 根据 segment 垃圾比例选择 compaction candidate
6. 将 live chunks 重写到新 segment
7. fully dead segment 到达删除延迟后删除文件并标记 DELETED
```

segment pin 会保护 reader 和 prepared write 复用的 segment。compaction 提交前再次校验 source segment、chunk 位置和引用状态。准备阶段失败可以回滚；尝试元数据提交后的失败保留新 segment，由 WAL 回放确定引用，避免误删可能已经提交的数据。

`RunGC` 通过 GCOptions.Compact 选择是否整理 segment。本次运行的非零 SafetyWindow 和正数 CandidateConfirmCycles 覆盖 store 配置；负数 SafetyWindow 关闭本次安全等待窗口。后台 GC 会启用 compaction。默认值见[配置](#配置)。

## 租约

`OpenObjectWithLease(ctx, tenantID, path, opts)` 一次申请对象快照全部 segment 的独立租约，容量充足后统一登记，返回 reader 和第一个 segment 的 handle。同 segment 的多个 handle 互不覆盖。reader.Close 释放其所有租约，显式 `Release` 只释放对应 handle 且可重复调用，segment pin 仍保护打开的 reader。

TTL 为 0 时使用默认 24h，最小 1min，最大 168h。Renew 对不存在/已释放的租约返回 `ErrLeaseNotFound`，对尚未清理的过期租约返回 `ErrLeaseExpired`；已释放或移除的 handle.ExpiresAt 返回零。`ExtendObjectLease` 续期 reader 的全部 segment 租约。

opts 为 nil 时启用自动续期；显式 opts 的 AutoRenew 控制开关。读取时每隔 RenewInterval 同步更新一次内存租约，使用申请 TTL；默认间隔 TTL/3，显式间隔必须大于 0 且小于 TTL。续期随实际读取触发。MaxConcurrentLeases 按 handle 数量限制，满额时先清理过期记录。

## 对象键分页

`ListObjectKeys` 按完整键的字节序读取当前租户根可达的文件键，包括降级文件。`Prefix` 按字面匹配，`foo` 可匹配 `foobar` 和 `foo/x`，`foo/` 匹配该目录下的键。空前缀读取整个租户。`Limit` 为 0 时默认 100，上限 1,000。

首次传空 `Cursor`，后续用同一 Store、租户和前缀传入 `NextCursor`。只要 `NextCursor` 非空即可继续，即使当前页没有键或页尾键已被删除。租户删除或重建后，旧游标返回 `ErrConflict`。每页读取当时的命名空间，游标之前的新键留待下一轮扫描。调用方基于枚举结果删除时，按自身的版本和引用规则复核候选键。

分页在元数据读锁内推进有限的目录项，并为定位游标访问必要的祖先。小目录局部排序，宽目录用可重建的有序索引定位前缀和游标。索引随已应用的目录项事务更新，恢复时从 checkpoint 和 WAL 得出的目录映射重建。

## 快照遍历与批量清理

`WalkAll` / `WalkTenant` 先构建一致性快照，再将 `WalkResult{TenantID, Path, Inode, Depth}` 交给回调。租户根路径为空、深度为 0。租户遍历只复制对应子树，Options 与实时元数据隔离。回调按 Workers 并发执行，顺序不保证；返回 false 全局停止并返回 `context.Canceled`。遍历和清理的 `BatchSize` 是快照建成后的回调队列容量。

`CleanupStore` 只删除普通文件，目录用于遍历；目录删除使用 `Remove` / `RemoveAll`。Filter 为 nil 时不选取文件。DryRun 仍执行相同筛选，但不写入。`CountStoreBeforeCleanup` 使用相同完整信息和筛选口径，返回匹配文件数量（files）。

删除前在元数据锁内复核快照 inode ID 和 generation。对象已消失则跳过；被替换或修改则返回 `ErrConflict`，保留当前对象。单项错误交给 ErrorHandler，继续其余对象并最终返回首个执行错误。ProgressCallback 串行调用，processed/total 表示遍历条目数，current 为当前租户完整统计；回调 false 全局停止。Filter 和 ErrorHandler 可并发执行。

## 恢复与观测 API

Store 提供以下恢复与观测入口：

```go
Health(ctx)
Stats(ctx)
Diagnose(ctx, opts)
Repair(ctx, opts)
RemoveStaleLock(baseDir)
RemoveFSStaleLock(fs, baseDir)
```

`Health` 做轻量 metadata 和路径可用性检查。它报告 Store 状态、WAL 和 checkpoint 健康状态、异常 segment 和启动恢复告警。

`Stats` 聚合内存 metadata，用于获取租户、inode、manifest、chunk、segment、字节和 GC 计数。

`Diagnose` 默认 dry-run 语义，可选扫描：

```text
CheckFiles:   metadata 引用的 segment 文件是否存在
CheckOrphans: data/segments 下未被 metadata 引用的文件
CheckStaging: data/staging 残留文件
MaxIssues:    返回问题数量上限
```

`Repair` 预览或执行元数据和文件清理，默认 dry-run；设置 `Apply: true` 且 DryRun 为 false 后执行修改：

```text
CleanStaging
CleanOrphans
ResetCompacting
DegradeMissing
ClearRefCountWarnings
```

文件清理与 COMPACTING 重置在调用方暂停写入和 GC、关闭写句柄后执行。`CheckObject` / `Scrub` 校验内容并将受损对象标记为 DEGRADED；调用方通过 `RepairObject` 提供完整替换内容，可用 BaseGeneration 检查对象版本。

### 进程锁与重启

Linux 上的 `Open` 和直接传入 `afero.OsFs` 的 `OpenFS` 对 `meta/LOCK/owner` 持有排他 `flock`。持锁贯穿恢复、写入和关闭。退出释放锁，保留目录和锁文件，重启可直接打开。第二个实例快速返回可用 `errors.Is(err, fs.ErrExist)` 判断的占用错误。`RemoveStaleLock` 和使用原生后端的 `RemoveFSStaleLock` 对新版锁做占用探测，保留文件。

升级前先关闭旧进程。若它留下普通 `meta/LOCK` 文件，确认进程已停止后运行 `RemoveStaleLock`。新版锁目录占用同一路径，旧版或自定义 afero 后端的独占创建会在该路径失败。其他平台和自定义后端使用普通锁文件，确认原进程已停止后可用 `RemoveFSStaleLock` 清理。

Linux 原生后端恢复成功后，分批清理 `meta` 顶层的 SUPER 和 CLEAN_SHUTDOWN 暂存文件。清理失败通过 `Health` 和 `Diagnose` 报告，Store 仍可打开并在下次启动重试。诊断条数有限时，优先报告 WAL 和数据恢复问题。

后台 GC 在 BackgroundGCInterval > 0 时随 Open 启动，默认关闭。`Close` 等待后台和在途工作，关闭句柄，尝试 checkpoint，关闭日志后释放锁。正常关闭标记在 checkpoint 和数据暂存清理成功后同步写入，下一次打开可靠移除该标记后才开放写入。标记用于跳过数据暂存和孤儿 segment 扫描，元数据始终完整校验。

## 配置

`Config`、`ChunkingConfig` 和 `GCConfig` 定义见 [config.go](./config.go)。`Config{}` 使用 `DefaultConfig`；数值零值应用默认值，布尔字段按传入值生效。

| 字段 | 默认值 | 约束或行为 |
|---|---|---|
| SegmentSize | 256 MiB | 正数；单条 chunk record 可超过目标 segment 大小 |
| MaxFileSize | 1 TiB | 正数，限制逻辑文件大小 |
| MaxTenantLength / MaxPathLength / MaxComponentLength | 128 / 4096 / 255 | 正数，单位为字节 |
| MaxOpenWriteSessions | 1024 | 正数，限制共享可写会话数量 |
| AllowExecutableFiles | false | 普通文件的执行位按此开关保留或清除 |
| Compression / Checksum | zstd / crc32c | 当前支持的编码组合 |
| DedupScope | tenant | tenant 或 global |
| Chunking.Algorithm | FastCDC | 算法名忽略大小写 |
| Chunking.MinSize / AvgSize / MaxSize | 512 KiB / 4 MiB / 16 MiB | 正整数，min ≤ avg ≤ max |
| GC.SafetyWindow / SegmentDeleteDelay | 24h / 24h | 负数关闭对应等待窗口 |
| GC.CandidateConfirmCycles | 2 | 正整数 |
| GC.CompactGarbageRatio | 0.6 | 有限值，范围 (0, 1] |
| GC.BackgroundGCInterval | 0 | 非负；正数启用后台 GC |
| GC.DefaultLeaseTTL | 24h | 至少 1min；申请租约时上限为 168h |
| GC.MaxConcurrentLeases | 10000 | 正整数，按独立租约数量计数 |

## 路径规则

- tenant ID 使用字母、数字、`_`、`-`、`.`，且为非空名称；`.` 和 `..` 是保留名称。
- object path 为非空相对路径，反斜杠统一为 `/`。每个 component 为普通名称，空 component、`.`、`..` 和 NUL 返回路径错误。
- rename 在同一 tenant 内执行。文件写入目标是普通文件路径，目录子项创建在目录路径下执行。
- `TenantFS` 使用 `io/fs` 路径规则，`.` 表示租户根目录。

## 性能边界与验证

元数据常驻内存。提交时在元数据写锁内检查 checkpoint 阈值，累计 128 笔事务或距打开 Store 或上次日志换代已满 30s 时触发。每次 Put 独立封存 segment。VFS 同一打开 inode 的非截断写入共用一次原文件复制，提交仍重新处理整个文件。`MaxFileSize` 是逻辑上限，元数据事务受 64 MiB frame 上限约束。

`benchmark_test.go` 覆盖写入、checkpoint、VFS、租约、快照遍历和对象键分页。分页基准包含首尾页、稀疏目录、索引重建和并发 Rename。分片缓冲减少逐记录系统调用，租户快照的复制成本随子树增长。

```sh
go test -run '^$' -bench . -benchmem ./...
make fmt lint test race cover vet
```

模块最低版本为 Go 1.23.3。`make lint` 默认用 Go 1.25.3 构建和运行 golangci-lint v2.6.0，并把检查器缓存到 `GOCACHE` 下。

恢复回归见 `checkpoint_test.go` / `transaction_recovery_test.go`，有限的故障交错与租约/清理/GC 混沌场景见 `recovery_chaos_test.go`。`recovery_linux_test.go` 覆盖强退重开后的 WAL 轮换和元数据暂存清理。

VFS 的共享可见性、身份与故障恢复回归见 `vfs_state_test.go`；其中固定种子的有限并发交错覆盖写入、Rename、删除、GC 和关闭。

# sync.py · 增量文件同步

用一个 Python 脚本同步两个目录。日常备份用 `sync`，持续同步用 `watch`，跨机器单向发送用 `serve` + `push`。要确认两边内容一致，用 `verify` 重新读取文件，不依赖上次的同步记录。

**第一次操作真实数据时，先用 `sync --dry-run` 看计划。** 默认单向同步会更新同名文件，但不删除目标独有的文件。需要双向写入或清理目标时，再分别选择 `--two-way` 或 `--delete`；两者不能同时使用。

## 安装与快速上手

准备 Python 3.10 或更高版本（示例使用 Python 3.12）。只用标准库，无需 `pip`、虚拟环境或后台服务。把 `sync.py` 复制到工作目录即可。以下示例使用 Bash，在 `sync.py` 所在目录开始：

```bash
python3 --version
python3 sync.py --version
python3 sync.py --help
python3 sync.py sync --help
```

`python3 sync.py --version` 显示工具版本号（当前为 `1.0.0`）。`restore` 后的 `--version ID` 则用于选择要恢复的文件版本。

### 用临时目录完成第一次同步

下面只操作新建的演示目录。**记下 `pwd` 输出的路径**，后面需要第二个终端时也在这个目录运行。后续本地示例按顺序沿用这组数据；想重来就从原项目目录重新创建一组。

```bash
demo=$(mktemp -d) && cp sync.py "$demo/" && cd "$demo" && pwd
mkdir -p source/docs source/empty target
printf '第一版\n' > 'source/docs/笔记 01.txt'
printf 'AAAABBBBCCCC' > source/data.bin

python3 sync.py scan source
python3 sync.py diff source target
python3 sync.py sync source target --dry-run
python3 sync.py sync source target
python3 sync.py status source target
python3 sync.py verify source target
```

`status` 应显示两端各 2 个文件、待同步 0、冲突 0，最后应看到“校验通过”。`target/empty/` 也会被创建。源、目标根目录都必须已存在；本地同步时不能相同或互相包含。路径含空格时请加引号。

## 命令速查

下表省略共同前缀 `python3 sync.py`。`SOURCE` 是第一个目录，`TARGET` 是第二个目录。`block-diff` 接受两个**文件**，不是目录。

| 命令 | 用途 | 会写入哪里 |
| --- | --- | --- |
| `scan DIR` | 递归列出相对路径、字节数、UTC 修改时间和链接指向 | 只读 |
| `status SOURCE TARGET` | 一行显示两端文件数、待同步数、冲突数和上次同步时间 | 只读 |
| `diff SOURCE TARGET` | 看新增、修改、重命名、冲突及目标多余文件 | 只读 |
| `block-diff FILE1 FILE2` | 定位内容不同的块，提示是否需要截短第二个文件 | 只读 |
| `verify SOURCE TARGET` | 不用缓存，逐路径核对两棵目录树 | 只读 |
| `sync SOURCE TARGET` | 执行一次增量同步，`--dry-run` 只预览 | 默认写目标，双向时写两边 |
| `restore DIR FILE` | 列出文件的历史版本；加 `--version ID` 选一个恢复 | 默认只读；恢复时先保存当前版本，再替换原文件 |
| `watch SOURCE TARGET` | 启动时同步一次，之后轮询变化 | 同 `sync` |
| `serve TARGET` | 常驻接收 TCP 推送 | 写接收目录 |
| `push SOURCE HOST` | 把源目录发送给运行 `serve` 的主机 | 写远端接收目录 |

只读和预览不会改变同步目录；显式指定的日志仍会写入目录外。旧版省略子命令的用法不再支持。

```text
$ python3 sync.py status source target
源文件：128  目标文件：126  待同步：3  冲突：1  上次同步：2026-12-26 15:30:00 UTC
```

`status` 沿用 `diff` 的忽略规则，文件数包含符号链接，不含目录。待同步统计新增、修改和重命名，冲突另计；单向不计目标多余文件，`--two-way` 计入反向变更。上次同步时间取自该目录对的状态文件修改时间，成功同步即刷新（含无变化），预览不刷新。

## 对比、校验与分块更新

| 想回答的问题 | 用什么 |
| --- | --- |
| 下次同步哪些文件？ | `diff`。有共同版本时，根据文件标识、大小、修改时间等复用未变化一侧的摘要。 |
| 只看各类差异有多少？ | `python3 sync.py diff source target --summary`。不列路径；加 `--two-way` 按方向统计，冲突单列。也可在 JSON 的 `diff` 分区设置 `"summary": true`。 |
| 按指定的删除或冲突策略会怎样处理？ | `sync --dry-run`，带上准备实际使用的选项。 |
| 同步前不希望复用内容摘要？ | `diff --checksum` 或 `sync --checksum`。仍按同步逻辑判断冲突和重命名。 |
| 同步后两边真的一致吗？ | `verify`。不读基线、不推断重命名、不修复文件。 |

### 故意损坏一个文件，再修复

把演示目标的中间 4 字节改掉，再把修改时间调回与源相同。下面最后一条命令**预期返回 1**，并列出 `内容不一致（SHA-256）：data.bin`。

```bash
printf 'AAAAxxxxCCCC' > target/data.bin
touch -r source/data.bin target/data.bin
python3 sync.py verify source target
```

先定位损坏的块，再从源端恢复。本例已有共同版本，只有目标被改动，因此单向同步以源为准。

```bash
python3 sync.py block-diff source/data.bin target/data.bin --block-size 4
python3 sync.py diff source target --checksum
python3 sync.py sync source target --checksum --block-size 4
python3 sync.py verify source target
```

`block-diff` 应列出 `#1`，偏移 4、长度 4。块号从 0 开始。`--block-size` 用正整数字节数，默认 65536（64 KiB），也适用于 `sync` 和 `watch`。本次同步从源写入 4 字节，从目标复用 8 字节。复用仍可能产生磁盘读写；插入或删除字节也可能让后续多个块发生变化。

`verify` 重新计算同路径普通文件的完整 SHA-256，比较权限位、链接文本、路径类型和目录（含空目录）。仅时间戳不同不算差异。它会列出缺失和多余路径，包括默认同步保留的目标独有文件。**一致返回 0，有差异或读取失败返回 1**；参数或配置解析错误返回 2。`diff` 成功列出差异时仍返回 0。

## 忽略、改名与删除

只想临时排除一些路径时，重复传 `--exclude`，不用改 `.syncignore`。给通配符加引号，避免被 shell 提前展开。同步和校验时传相同的规则：

```bash
python3 sync.py sync source target --exclude '*.tmp' --exclude 'build/'
python3 sync.py verify source target --exclude '*.tmp' --exclude 'build/'
```

`scan`、`status`、`diff`、`sync`、`verify`、`watch` 和 `push` 都支持此选项。临时规则与 `.syncignore` 取并集，匹配的目标项也不会被 `--delete` 删除。JSON 配置可写 `"exclude": ["*.tmp", "build/"]`；命令行传入 `--exclude` 时替换配置中的列表，不影响 `.syncignore`。

在源目录根部放一个 UTF-8 的 `.syncignore`，每行一条规则。下面的 `scratch.tmp` 不会被复制，但 `.syncignore` 自身会同步。

```bash
printf '%s\n' '*.tmp' 'build/' '/local.txt' 'docs/draft-?.md' > source/.syncignore
printf '临时数据\n' > source/scratch.tmp
python3 sync.py sync source target
test ! -e target/scratch.tmp
```

- 空行和以 `#` 开头的行会被忽略。`*` 匹配任意数量的字符，`?` 匹配一个字符，都不跨 `/`。
- `*.tmp` 匹配各层文件名，`build/` 跳过各层同名目录。`/local.txt` 只匹配根部文件，`docs/draft-?.md` 从根部匹配。
- 单向操作和 `verify` 用源端规则过滤两边；双向同步取两端规则的并集。匹配的目标项不会被 `--delete` 清理。`watch` 会重新读取规则。

下面把源端笔记改名，并在目标端放一个多余文件。**看过预览后再执行最后一行**，它也会删除 `target/obsolete.txt`。

```bash
mv 'source/docs/笔记 01.txt' 'source/docs/定稿.txt'
printf '旧副本\n' > target/obsolete.txt
python3 sync.py sync source target --delete --dry-run
python3 sync.py sync source target --delete
```

单向同步按大小和 SHA-256 识别唯一匹配的改名。默认从目标本地复制出新名字并保留旧名；加 `--delete` 优先直接改名，跨文件系统等情况下先复制并校验，再移除旧名。候选不唯一时不猜测。

`--delete` 处理多余文件和链接本身，**不删除目录**。完全没有同步基线时，未匹配改名的目标独有文件默认改名保留；`--conflict target` 保留原名，`--conflict source` 才直接删除。有基线以后，普通多余文件会被直接清理，不要把首次保护当作回收站。

## 保留和找回历史版本

`sync`、`watch` 和接收端 `serve` 支持 `--keep-versions N`（JSON 配置为 `keep_versions`）。默认 `0` 关闭，不会删除已有历史。设为正整数后，每个普通文件在内容被覆盖前保存独立副本，成功覆盖后只保留该路径最近 N 个旧版本。双向同步保存在实际被覆盖的一端。新建、删除、仅权限或时间变化、符号链接和预览不生成历史。

启用历史后，还可以限制整个 `.sync-history` 的份数和总字节数。例如，每个文件最多 5 版，整个目录最多 1000 份、合计 1 GiB：

```bash
python3 sync.py sync source target --keep-versions 5 --history-max-count 1000 --history-max-bytes 1073741824
```

JSON 对应 `history_max_count` 和 `history_max_bytes`，均为非负整数，默认 `0` 表示该项不限。每轮同步或接收成功后，即使没有新增版本，也会按版本名中的 UTC 保存时间跨文件删除最旧的副本，直到两项都达标。双向同步两端分别计算。**整个历史目录至少留下最新一份**，即使它单独超过字节上限；较早的文件可能不再有历史。预览不会清理。

下面继续使用演示目录。`restore` 的第一个参数是保存历史的根目录，第二个是相对文件路径。省略 `--version` 或指定 `--list` 只列出版本，按保存时间从新到旧排列。

```bash
printf '新内容\n' > source/docs/定稿.txt
python3 sync.py sync source target --keep-versions 3
python3 sync.py restore target docs/定稿.txt --list
python3 sync.py restore target docs/定稿.txt --version 1
cat target/docs/定稿.txt
python3 sync.py restore target docs/定稿.txt --version 1
cat target/docs/定稿.txt
```

第一次恢复后应看到“第一版”。恢复前的“新内容”自动成为最新历史，所以再次恢复第 1 份就能找回它。序号会变；要锁定某一版，可把 `1` 换成列表中的完整 UTC 时间戳（如 `20261226T153000.123456Z`，包含可能的重名序号）。副本也可在 `.sync-history/相对文件路径/` 中直接打开。

恢复不会清理已有历史。当前文件已删除时可直接恢复。备份失败会停止覆盖。历史与 `--conflict both` 的冲突副本相互独立，`--delete` 本身不会清理历史。

**恢复前先暂停 `watch`。** `restore` 只改指定目录的文件，不改另一端或同步基线。如果恢复的是单向同步的目标文件，下次同步仍可能用源版覆盖它。

## 冲突策略与双向同步

工具把两个版本分别和上次共同版本比较，不按谁的时间戳更新决定胜负。两端都改了且结果不同，或没有共同版本而同路径内容不同，就可能发生冲突。**只有目标单边修改时，单向同步通常会覆盖它，`both` 并不是全量备份。**

| `--conflict` | 单向：同路径双方改动 | 双向：同路径双方改动 |
| --- | --- | --- |
| `both`（默认） | 在目标原目录另存目标旧版，原路径用源版 | 同样保留目标副本，两端原路径用源版 |
| `source` | 源版覆盖目标，不留副本 | 两端用第一个目录的版本 |
| `target` | 跳过该冲突，不写回源端，下次仍会提示 | 第二个目录的版本写回第一个目录 |

### 亲手制造一次冲突

```bash
printf 'base\n' > source/note.txt
python3 sync.py sync source target
printf 'mine\n' > source/note.txt
printf 'yours\n' > target/note.txt
python3 sync.py sync source target --conflict target --dry-run
python3 sync.py sync source target --conflict both
cat target/note.txt target/note.conflict-*.txt
```

最后依次输出 `mine` 和 `yours`。副本名形如 `note.conflict-20261226-153000.txt`（UTC），重名追加序号，超长时改用短哈希并尽量保留扩展名。实际处理冲突后，目标 `.sync-state/` 下的 `*.conflicts.json` 记录路径、处理方式及副本位置。

### 把第二个目录的新文件带回来

```bash
printf '来自另一端\n' > target/reply.txt
python3 sync.py diff source target --two-way
python3 sync.py sync source target --two-way
python3 sync.py verify source target
```

`--two-way`（别名 `--bidirectional`）可用于 `status`、`diff`、`sync` 和 `watch`。请保持两个目录的参数顺序不变。双向会补齐新增文件和空目录，传播单边修改，**不传播删除**：删掉的文件会从另一端补回，改名可能保留新旧两个名字。

一边删除、另一边修改时，双向始终用修改版补回删除端，不受冲突策略影响。单向下若源端删除、目标端修改，只有同时指定 `--delete --conflict source` 才会删除该目标文件。

## JSON 配置与日志

在演示目录创建 `job.json`。这里刻意不叫 `sync.json`，避免影响其他示例。项目里的 `sync.example.json` 还提供 `status`、`watch`、`serve` 和 `push` 的配置，以及历史保留上限示例。

```bash
cat > job.json <<'JSON'
{
  "sync": {
    "source": "./source",
    "target": "./target",
    "dry_run": true,
    "checksum": true,
    "conflict": "both",
    "block_size": 65536,
    "log_file": "./logs/sync.jsonl"
  },
  "verify": {
    "source": "./source",
    "target": "./target"
  }
}
JSON
```

第一条只预览，第二条用命令行覆盖 `dry_run`，第三条读取 `verify` 分区。最后一条完全跳过配置。

```bash
python3 sync.py --config job.json sync
python3 sync.py sync --config job.json --no-dry-run --verbose
python3 sync.py verify --config job.json
tail -n 1 logs/sync.jsonl
python3 sync.py diff source target --no-config
```

- **命令行 > 配置文件 > 内置默认值**。默认自动读取当前工作目录的 `sync.json`。`--config FILE` 只读指定文件；在不可信目录中使用 `--no-config`，避免意外启用删除或改用其他收件地址。
- 每个子命令读取自己的分区，不继承 `sync` 的设置。只供一个命令用时也可以直接写一层参数。配置相对路径以配置文件所在目录为准，命令行路径以当前工作目录为准。
- 配置键可用下划线或连字符。开关用 JSON 的 `true` / `false`；命令行可用 `--no-delete`、`--no-checksum` 等关闭。配置和日志选项可以放在子命令前或后。
- 默认不写日志。`--log-file FILE` 追加 UTF-8 JSON 行，包含 UTC 时间、操作、路径、结果和失败原因。日志须放在同步目录外，每个进程单独用一个文件；约 5 MiB 轮转，保留 3 份备份。
- `sync`、`watch`、`push` 在终端显示进度、平均速率和剩余时间。重定向输出时关闭进度；`--verbose` 改为向标准错误输出详细日志。

## cron：定时同步

例如每 5 分钟执行一次，用绝对路径避免依赖 cron 的工作目录：

```cron
*/5 * * * * /usr/bin/python3 /opt/sync.py sync /srv/source /srv/target --no-config
```

命令行 `sync` 和 `watch` 自动独占目标目录的 `.sync-state/sync.lock`，`watch` 在监听期间持续持锁。若已有实例持锁，新实例不等待，向标准错误报告跳过并以 `1` 退出。进程正常退出或被强杀后，系统自动释放锁。锁文件会保留，不要手动删除。`--dry-run` 不加锁。

## watch：持续同步

终端 A 在演示目录运行，保持进程不退出：

```bash
python3 sync.py watch source target --interval 0.5 --debounce 1
```

终端 B 打开同一演示目录，创建文件：

```bash
printf 'watch works\n' > source/live.txt
```

等终端 A 再次显示“同步完成”，在终端 B 检查结果：

```bash
cat target/live.txt
```

看到 `watch works` 后，在终端 A 按 **Ctrl+C**。`watch` 启动时立即同步一次；`--interval` 是轮询秒数（默认 1，必须大于 0），`--debounce` 是最后一次变化后的等待秒数（默认 2，0 表示不等待）。默认只观察源端，`--two-way` 观察两端。加 `--checksum` 会在每轮读取文件内容，适合需要检测同大小、同修改时间改动的场景。

## 远程模式：serve 接收，push 发送

**TCP 协议没有认证和加密。能连接的人就能写入或覆盖接收目录。** 只在可信、隔离的网络使用，不要暴露到公网。接收目录应专用，收到的符号链接可能指向目录外。

### 在本机用两个终端试传

终端 A 仍在演示目录。创建独立的接收目录，启动服务并等待出现 `TCP 127.0.0.1:8765`：

```bash
mkdir received
python3 sync.py serve received --host 127.0.0.1 --port 8765 --workers 2
```

终端 B 在同一演示目录执行。这里创建一个小文件、一个 128 KiB 文件和一个空目录，推送后再用本地路径校验：

```bash
mkdir -p outgoing/empty
printf 'hello\n' > outgoing/hello.txt
python3 -c 'from pathlib import Path; Path("outgoing/sample.bin").write_bytes(b"x" * 131072)'
python3 sync.py push outgoing 127.0.0.1 --port 8765 --workers 2 --rate-limit 512KiB/s
python3 sync.py verify outgoing received
```

应收到 2 个文件，共 131078 字节。校验通过后，在终端 A 按 **Ctrl+C** 停止服务。若端口已被占用，接收端用 `--port 0` 自动选端口，再把实际打印的端口填到发送端。

### 换成两台机器

1. 两台机器都准备好 `sync.py`。接收机先建好接收目录，把 `serve --host` 后面的地址改为接收机在可信网络中的本机 IPv4 地址。默认的 `127.0.0.1` 只允许本机连接。
2. 发送机运行 `push`，把源目录后的主机地址改为同一个接收机地址，端口与服务端一致。接收路径由 `serve` 决定，不由发送机指定。
3. 等发送机显示“推送完成”。`verify` 只能比较当前机器可访问的两条路径，不能直接连接 `serve`；上面的校验命令适用于同机演示或已挂载的目录。

| 选项或行为 | 具体含义 |
| --- | --- |
| `--workers N` | 两端分别设置，默认 4，范围 1–32。不同文件可并发，单个文件不拆到多条连接。 |
| `--rate-limit RATE` | 仅 `push`，默认不限速。所有连接共享上限；`1MB/s` 是每秒 1,000,000 字节，也可写 `512KiB/s` 或每秒字节数。限速包括协议头，完成摘要只统计实际发送的文件内容。 |
| 覆盖范围 | 每次重新遍历并推送源端未忽略的内容，覆盖同名普通文件，不清理接收端多余项。不使用本地同步基线，不支持双向或冲突策略。 |
| 传输中断 | 服务恢复后重跑同一条 `push`。大于 64 KiB 的文件可从接收端验证过的连续块续传。已完成文件仍会重发；之前成功的文件不回滚。 |

## 文件、状态与故障恢复

普通文件保留修改时间和系统支持的 `rwx` 权限。符号链接保留指向文本，不跟随外部链接、死链或目录循环。普通文件与链接同名但类型不同时，工具不会自动替换，请先人工确认。防重入锁只覆盖命令行 `sync` 和 `watch` 的目标目录；不要同时用 `restore`、`serve` 或其他程序写入该目录。

| 遇到的情况 | 如何处理 |
| --- | --- |
| 本地传输被强杀 | 原命令重跑。未完成内容在文件所在目录的 `.sync-partials/`，重启会验证记录，丢弃不完整或损坏的尾部。源文件或块大小变化时从头传。 |
| 写入或刷盘时磁盘已满 | 看报错中的目标路径，释放空间后重跑。`sync` 清理该文件的临时数据和进度，保留旧文件及已完成的其他文件，不执行后续删除。请为当前文件预留一个完整新版本的空间。 |
| 同步期间源文件变化 | 普通文件会自动重试一次；仍不稳定则等写入结束后重跑。`watch` 遇到源变化或文件消失会在下一轮重试。 |
| 状态丢失或损坏 | 按首次同步保守比较。损坏时会警告，实际同步成功后备份损坏状态并重建；预览不修复。 |
| 同步成功但 `verify` 仍有差异 | 先检查目标多余文件、空目录、跳过的冲突和权限。双向同步取两端忽略规则并集，`verify` 只按第一个目录的规则检查。 |

普通文件先暂存、校验整文件 SHA-256、刷盘，再替换目标。**原子替换以文件为单位，不是整个目录的事务。** 目标 `.sync-state/` 按两个目录的绝对路径保存共同版本和冲突报告。`.sync-state/`、`.sync-partials/`、`.sync-history/` 和时间戳冲突副本是保留项，扫描、校验和删除会跳过它们。

演示结束后，先停止 `watch` 和 `serve`，退出演示目录，再按开头 `pwd` 打印的路径清理临时数据。

## 项目文件与测试

```text
sync.py            同步工具，运行时只需此文件
test_sync.py       标准库 unittest 测试
sync.example.json  可选的分命令配置示例
README.md          使用与故障恢复指南
HANDOFF.md         开发交接与验收记录
```

在项目根目录运行全量测试。测试数据放在临时目录，以下命令也禁止子进程生成字节码缓存：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -v
```

2026-12-26，`sync.py 1.0.0`，Python 3.12.3：共 206 项，205 通过、1 跳过、0 失败、0 错误。当前环境不允许本机 TCP 监听，跳过了真实多连接测试。可在允许监听回环地址的环境中单独复测：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v test_sync.SyncTests.test_push_tcp_cli_serves_multiple_connections
```

<details>
<summary>开发参考：TCP v1 消息格式</summary>

控制消息为 4 字节无符号大端长度，后接相应长度的 UTF-8 JSON 对象（1–65536 字节）。路径用 `/` 分隔，必须为相对路径，不能经过软链父目录，也不能使用空分量、`.`、`..`、反斜杠、冒号或保留目录。

1. 每条连接以 `{"type":"push","version":1}` 开始，目录用 `dir` 和 `path`，链接用 `symlink`、`path`、`target` 和 `directory`。
2. 普通文件头 `file` 带 `path`、`size`、`mtime_ns` 和可选 `mode`（0–511）。扩展头 `resume_file` 另带 `source_id`，接收端回复 `resume` 和 `offset`，偏移必须是 64 KiB 的整数倍或文件末尾。
3. 紧接原始文件字节，不加块头；续传只发剩余部分。之后发送 `end_file`，其 `sha256` 是整个文件的 64 位小写十六进制摘要。
4. 客户端发 `done`，服务端回 `ok`、`files`、`bytes` 或 `error`、`message`。确认字节数包含续传跳过的前缀。所有连接都确认成功后，客户端才报告成功。

</details>

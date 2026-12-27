# 同步工具 1.0.0 · 最终交接 · 2026-12-26

本轮开发已收尾。Python 3.10+，仅用标准库。运行只需 `sync.py`；另有 `test_sync.py`、`sync.example.json`、`README.md` 和本文件 `HANDOFF.md`。`python3 sync.py --version` 显示工具版本，`restore --version ID` 选择文件历史版本。

## 最终验收

- Python 3.12.3，`PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -v`：206 项，205 通过，1 跳过，0 失败，0 错误。包含 `diff --summary`、工具版本和全部 10 个子命令的帮助测试。
- README 本地示例实跑通过：首次同步、预览、状态、摘要、校验、排除、改名删除、历史恢复、冲突、双向、配置与日志、`watch` 实时更新和 Ctrl+C 退出。故意损坏文件后 `verify` 如预期返回 1，修复写入 4 字节、复用 8 字节，复验通过。cron 示例替换为临时路径后手动执行，未安装定时任务。
- 唯一未验证的实机流程：本环境禁止 TCP 监听，`serve` 在 `127.0.0.1:8765` 启动失败，未执行后续推送与接收目录校验。真实多连接测试单独复测仍跳过；允许监听回环地址时运行 `python3 -B -m unittest -v test_sync.SyncTests.test_push_tcp_cli_serves_multiple_connections`。
- 测试和示例均在独立临时目录运行，结束后已移除。项目内未发现测试数据、恢复副本、同步状态或字节码缓存残留。原有批处理脚本和运行日志不属于工具交付文件，已保留。

## 维护要点

- `scan`、`status`、`diff`、`block-diff`、`verify` 只读。`diff --summary` 按类别汇总，不列路径。`status` 复用对比结果，冲突单列；上次同步时间取目录对状态文件的修改时间（UTC），无变化的成功同步也刷新。
- `sync`、`watch` 支持分块增量、续传、重命名、双向、冲突处理、忽略规则、权限和链接。命令行写入时独占目标 `.sync-state/sync.lock`；冲突退出 1，进程退出自动解锁，勿删锁文件。
- `keep_versions > 0` 时启用历史。`history_max_count` 和 `history_max_bytes` 按根目录限制总份数和总字节数，0 不限，至少保留最新一份。`restore` 不更新同步基线。
- `serve`、`push` 用于可信网络的单向 TCP 传输，支持并发、限速和断点续传。配置、日志、恢复步骤及协议见 `README.md`。

后续改动默认只跑相关测试，回复简短。

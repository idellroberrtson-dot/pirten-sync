import errno
import hashlib
import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from io import BytesIO, StringIO
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import DEFAULT, MagicMock, patch

import sync


MTIME_NS = 1_790_000_000_123_456_789
LATER_NS = MTIME_NS + 5_000_000_000
SCRIPT = Path(__file__).resolve().with_name("sync.py")


class TerminalOutput(StringIO):
    def isatty(self):
        return True


def write_file(root: Path, name: str, contents: bytes, mtime_ns: int = MTIME_NS) -> Path:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(contents)
    os.utime(path, ns=(mtime_ns, mtime_ns))
    return path


class SyncTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "source"
        self.target = self.root / "target"
        self.source.mkdir()
        self.target.mkdir()

    def run_cli(self, *args: str) -> str:
        result = subprocess.run(
            [sys.executable, str(SCRIPT), *args], cwd=self.root,
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def assert_cli_error(self, code, args, *messages):
        with (
            patch.object(sys, "argv", ["sync.py", *map(str, args)]),
            patch("sys.stderr", StringIO()) as errors, patch("sys.stdout", StringIO()) as output,
            self.assertRaises(SystemExit) as failure,
        ):
            sync.main()
        self.assertEqual(failure.exception.code, code, errors.getvalue())
        self.assertNotIn("Traceback", output.getvalue() + errors.getvalue())
        self.assertNotIn("[Errno", errors.getvalue())
        for message in messages:
            self.assertIn(message, errors.getvalue())

    def test_cli_tool_version_exits_without_command_or_valid_config(self):
        write_file(self.root, "sync.json", b"invalid")
        self.assertEqual(self.run_cli("--version"), f"sync.py {sync.__version__}\n")
        self.assertIn("--version", self.run_cli("--help"))

    def test_cli_help_for_each_subcommand(self):
        expected = {
            "scan": ("符号链接", "不跟随"),
            "status": ("只读", "待同步", "反向新增"),
            "diff": ("--summary", "只读", "反向新增"),
            "block-diff": ("普通文件", "截短"),
            "verify": ("SHA-256", "文件权限", "链接指向"),
            "sync": ("--delete", "不删目录", "不复用基线摘要"),
            "watch": ("--debounce", "目标锁", "不传播删除"),
            "restore": ("--version ID", "时间戳"),
            "serve": ("0–65535", "自动分配"),
            "push": ("1–65535", "续传", "--rate-limit"),
        }
        self.assertEqual(set(expected), set(sync.build_parser().commands.choices))
        for command, terms in expected.items():
            with self.subTest(command=command):
                output = self.run_cli(command, "--help")
                for term in terms:
                    self.assertIn(term, output)

    def test_cli_explains_missing_paths_and_wrong_directory_type(self):
        missing = self.root / "missing"
        regular = write_file(self.source, "file", b"content")
        self.assert_cli_error(2, ["sync", self.source, missing, "--no-config"], "目录不存在", str(missing), "创建")
        self.assert_cli_error(2, ["scan", regular, "--no-config"], "不是目录", str(regular))
        self.assert_cli_error(1, ["block-diff", regular, missing, "--no-config"], "路径不存在", str(missing))
        self.assertFalse(missing.exists())

    def test_cli_explains_permission_errors_during_parsing_and_transfer(self):
        with patch.object(Path, "stat", side_effect=PermissionError(errno.EACCES, "Permission denied")):
            self.assert_cli_error(2, ["scan", self.source, "--no-config"], "权限不足", str(self.source))
        write_file(self.source, "file", b"content")
        blocked = self.target / sync.PARTIAL_DIR
        with patch("sync._prepare_partials", side_effect=PermissionError(errno.EACCES, "Permission denied", str(blocked))):
            self.assert_cli_error(1, ["sync", self.source, self.target, "--no-config"], "权限不足", str(blocked), "读写")
        self.assertFalse((self.target / "file").exists())

    def test_cli_explains_config_errors_with_filename_and_location(self):
        config = self.root / "settings.json"
        args = ["sync", self.source, self.target, "--config", config]
        self.assert_cli_error(2, args, str(config), "不存在")
        for data, expected in (
            (b'{\n  "delete":\n}', ("JSON 格式错误", "第 3 行", "第 1 列")),
            (b'\xff', ("UTF-8",)),
            (b'{"delete": "false"}', ("delete", "true", "false")),
            (b'{"deleete": true}', ("未知", "deleete")),
        ):
            with self.subTest(data=data):
                config.write_bytes(data)
                self.assert_cli_error(2, args, str(config), *expected)

    def test_cli_explains_busy_port_with_address_and_alternative(self):
        with patch("sync.socket.create_server", side_effect=OSError(errno.EADDRINUSE, "Address already in use")):
            self.assert_cli_error(1, ["serve", self.target, "--port", "9012", "--no-config"],
                                  "端口已被占用", "127.0.0.1:9012", "--port")

    def read_events(self, path):
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def test_log_quiet_default_and_verbose_without_file(self):
        name = "笔记.txt"
        command = ["sync.py", "sync", str(self.source), str(self.target), "--no-config"]
        write_file(self.source, name, b"one")
        with (
            patch.object(sys, "argv", command), patch("sys.stdout", StringIO()) as output,
            patch("sys.stderr", StringIO()) as errors,
        ):
            sync.main()
        self.assertIn("同步完成", output.getvalue())
        self.assertNotIn(name, output.getvalue())
        self.assertEqual(errors.getvalue(), "")
        write_file(self.source, name, b"new version", LATER_NS)
        with (
            patch.object(sys, "argv", command + ["--verbose"]), patch("sys.stdout", TerminalOutput()) as output,
            patch("sys.stderr", StringIO()) as errors,
        ):
            sync.main()
        self.assertNotIn("ETA", output.getvalue())
        events = [json.loads(line) for line in errors.getvalue().splitlines()]
        self.assertEqual([event["operation"] for event in events if event["file"] == name], ["update"])
        self.assertCountEqual(self.root.iterdir(), [self.source, self.target])

    def test_log_verbose_matches_file_for_reverse_conflict_resolution(self):
        path = self.root / "sync.log"
        write_file(self.source, "data", b"left")
        write_file(self.target, "data", b"right")
        command = ["sync.py", "--verbose", "sync", str(self.source), str(self.target),
                   "--two-way", "--conflict", "target", "--log-file", str(path)]
        with (
            patch.object(sys, "argv", command), patch("sys.stdout", StringIO()), patch("sys.stderr", StringIO()) as errors,
        ):
            sync.main()
        self.assertEqual(errors.getvalue(), path.read_text(encoding="utf-8"))
        conflict, resolved = [event for event in self.read_events(path) if event["file"] == "data"]
        self.assertEqual((conflict["operation"], conflict["action"]), ("conflict", "target"))
        self.assertEqual((resolved["destination"], resolved["result"]), (str(self.source), "success"))

    def test_log_appends_preview_and_completed_file_operations(self):
        path = self.root / "logs" / "sync.log"
        for name in ("old", "remove", "edit"):
            write_file(self.source, name, name.encode())
        sync.sync_directories(self.source, self.target)
        (self.source / "old").rename(self.source / "new")
        (self.source / "remove").unlink()
        write_file(self.source, "edit", b"updated", LATER_NS)
        write_file(self.source, "目录/新文件", b"contents")
        command = ("--log-file", "logs/sync.log", "sync", "source", "target", "--delete")
        self.run_cli(*command, "--dry-run")
        self.assertTrue((self.target / "remove").exists())
        self.assertFalse((self.target / "new").exists())
        self.run_cli(*command)
        events = self.read_events(path)
        for event in events:
            self.assertEqual(datetime.fromisoformat(event["time"]).tzinfo, timezone.utc)
        for result in ("dry-run", "success"):
            files = [event for event in events if event["result"] == result and event["operation"] != "sync"]
            self.assertCountEqual([(event["operation"], event["file"]) for event in files], [
                ("mkdir", "目录"), ("copy", "目录/新文件"), ("update", "edit"), ("rename", "new"), ("delete", "remove"),
            ])
            self.assertEqual(next(event for event in files if event["operation"] == "rename")["old"], "old")

    def test_log_partial_failure_keeps_prior_results_and_error(self):
        path = self.root / "run.log"
        for name in ("first", "second", "third"):
            write_file(self.source, name, b"text")
        command = ["sync.py", "sync", str(self.source), str(self.target), "--log-file", str(path)]
        with (
            patch.object(sys, "argv", command), patch("sys.stderr", StringIO()) as errors,
            patch("sync.transfer_file", wraps=sync.transfer_file, side_effect=[DEFAULT, OSError("disk full")]),
            self.assertRaises(SystemExit) as failure,
        ):
            sync.main()
        self.assertEqual(failure.exception.code, 1)
        self.assertNotIn("first", errors.getvalue())
        events = self.read_events(path)
        self.assertEqual([(event["file"], event["result"]) for event in events if event["operation"] == "copy"],
                         [("first", "success"), ("second", "failed")])
        self.assertEqual(events[-2]["error"], "disk full")
        self.assertEqual((events[-1]["operation"], events[-1]["result"]), ("sync", "failed"))

    def test_log_rotates_and_discards_oldest_records(self):
        path = self.root / "run.log"
        with patch("sync.LOG_MAX_BYTES", 512), closing(sync.SyncLog(path)) as log:
            for index in range(40):
                log.event("copy", f"item-{index}", "success")
        self.assertCountEqual([item.name for item in self.root.glob("run.log*")],
                              ["run.log", "run.log.1", "run.log.2", "run.log.3"])
        recent = []
        for suffix in (".3", ".2", ".1", ""):
            current = self.root / ("run.log" + suffix)
            self.assertLessEqual(current.stat().st_size, 512)
            recent.extend(event["file"] for event in self.read_events(current))
        self.assertNotIn("item-0", recent)
        self.assertEqual(recent, [f"item-{index}" for index in range(40 - len(recent), 40)])

    def test_log_rejects_sync_roots_before_writing(self):
        write_file(self.source, "data", b"pending")
        for root in (self.source, self.target):
            path = root / "logs" / "sync.log"
            command = ["sync.py", "sync", str(self.source), str(self.target), "--log-file", str(path)]
            with (
                self.subTest(root=root), patch.object(sys, "argv", command), patch("sys.stderr", StringIO()) as errors,
                self.assertRaises(SystemExit) as failure,
            ):
                sync.main()
            self.assertEqual(failure.exception.code, 1)
            self.assertIn("--log-file", errors.getvalue())
            self.assertFalse(path.parent.exists())
            self.assertEqual(list(self.target.iterdir()), [])

    def test_log_rejects_hard_link_to_source(self):
        source = write_file(self.source, "notes", b"original")
        path = self.root / "sync.log"
        try:
            os.link(source, path)
        except OSError as error:
            self.skipTest(f"无法创建硬链接：{error}")
        with self.assertRaisesRegex(ValueError, "--log-file"):
            sync.SyncLog(path)
        self.assertEqual(source.read_bytes(), b"original")

    def test_log_watch_config_relative_path_and_retry(self):
        config = write_file(self.root, "settings/watch.json", json.dumps({
            "source": "../source", "target": "../target", "log_file": "run.log", "verbose": True,
        }).encode())
        write_file(self.source, "data", b"pending")
        with (
            patch.object(sys, "argv", ["sync.py", "watch", "--config", str(config), "--no-verbose"]),
            patch("sys.stderr", StringIO()) as errors, patch("sys.stdout", StringIO()),
            patch("sync.time.sleep", side_effect=[None, KeyboardInterrupt]),
            patch("sync.transfer_file", wraps=sync.transfer_file, side_effect=[sync.SourceChangedError("busy"), DEFAULT]),
        ):
            sync.main()
        self.assertNotIn("data", errors.getvalue())
        events = self.read_events(config.parent / "run.log")
        self.assertIn("retry", [event["result"] for event in events])
        self.assertEqual([event["result"] for event in events if event["file"] == "data"], ["failed", "success"])

    def test_config_auto_loads_example_and_cli_can_disable_preview_or_config(self):
        example = SCRIPT.with_name("sync.example.json").read_bytes()
        write_file(self.root, "sync.json", example)
        write_file(self.source, "item", b"one")
        self.assertIn("仅预览", self.run_cli("sync"))
        self.assertEqual(list(self.target.iterdir()), [])
        self.assertIn("同步完成", self.run_cli("sync", "--no-dry-run"))
        self.assertEqual((self.target / "item").read_bytes(), b"one")
        self.assertIn("校验通过", self.run_cli("verify"))
        write_file(self.source, "other", b"two")
        self.run_cli("--no-config", "sync", "source", "target")
        self.assertEqual((self.target / "other").read_bytes(), b"two")

    def test_config_push_paths_rates_and_cli_override_including_builtin_defaults(self):
        path = write_file(self.root, "settings.json", json.dumps({
            "push": {"source": "source", "host": "example.test", "port": 9000, "workers": 2, "rate-limit": "1MB/s"},
            "serve": {"target": "target", "workers": 3},
        }).encode())
        parser = sync.build_parser()
        args = parser.parse_args(["--config", str(path), "push"])
        self.assertEqual((args.source, args.host, args.port), (self.source, "example.test", 9000))
        self.assertEqual((args.workers, args.rate_limit), (2, 1_000_000))
        args = parser.parse_args([
            "push", str(self.target), "127.0.0.1", "--config", str(path), "--workers", "4",
            "--port", "8765", "--rate-limit", "512KiB/s",
        ])
        self.assertEqual((args.source, args.host, args.port), (self.target, "127.0.0.1", 8765))
        self.assertEqual((args.workers, args.rate_limit), (4, 524288))
        args = parser.parse_args(["serve", "--config", str(path)])
        self.assertEqual((args.target, args.workers, args.host), (self.target, 3, "127.0.0.1"))

    def test_config_flat_options_boolean_overrides_and_exclusive_modes(self):
        path = write_file(self.root, "watch.json", json.dumps({
            "source": "source", "target": "target", "checksum": True, "delete": True,
            "block_size": 4096, "conflict": "target", "interval": 0.5, "debounce": 3,
        }).encode())
        command = ["watch", "--config", str(path)]
        parser = sync.build_parser()
        args = parser.parse_args(command)
        self.assertTrue(args.checksum and args.delete)
        self.assertEqual((args.block_size, args.conflict, args.interval, args.debounce), (4096, "target", 0.5, 3))
        args = parser.parse_args(command + ["--no-checksum", "--two-way", "--conflict", "both", "--debounce", "0"])
        self.assertTrue(args.two_way)
        self.assertFalse(args.checksum or args.delete)
        self.assertEqual((args.conflict, args.interval, args.debounce), ("both", 0.5, 0))

    def test_config_rejects_missing_malformed_unknown_and_mistyped_settings(self):
        parser = sync.build_parser()
        path = self.root / "bad.json"
        command = ["sync", str(self.source), str(self.target), "--config", str(path)]
        for contents in (None, "{", "[]", '{"sync": 1}', '{"deleete": true}', '{"delete": "false"}',
                         '{"block_size": true}', '{"conflict": "invalid"}', '{"delete": true, "two_way": true}'):
            if contents is not None:
                path.write_text(contents, encoding="utf-8")
            with self.subTest(contents=contents), patch("sys.stderr", StringIO()), self.assertRaises(SystemExit):
                parser.parse_args(command)
        with patch("sys.stderr", StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["sync", "--no-config"])

    def test_progress_throttles_one_line_and_excludes_resume_from_rate(self):
        with (
            patch("sys.stdout", TerminalOutput()) as output,
            patch("sync.time.monotonic", return_value=0) as clock,
            sync.terminal_progress() as meter,
        ):
            meter.start(6000)
            meter.advance(2000, skipped=True)
            clock.return_value = 0.1
            meter.advance(500)
            self.assertEqual(output.getvalue().count("\r"), 1)
            clock.return_value = 1
            meter.advance(500)
            self.assertRegex(output.getvalue(), r"50%\s+1\.00 KB/s\s+ETA 00:00:03")
            clock.return_value = 4
            meter.advance(3000)
            self.assertNotIn("100%", output.getvalue())
        self.assertEqual(output.getvalue().count("\n"), 1)
        self.assertRegex(output.getvalue(), r"100%\s+1\.00 KB/s\s+ETA 00:00:00\s*$")

    def test_progress_sync_cli_combines_both_directions(self):
        write_file(self.source, "left", b"12345678")
        write_file(self.target, "right", b"abcdefgh")
        args = ["sync.py", "sync", str(self.source), str(self.target), "--two-way", "--block-size", "4"]
        with (
            patch.object(sys, "argv", args), patch("sys.stdout", TerminalOutput()) as output,
            patch("sync.time.monotonic", side_effect=range(100)),
        ):
            sync.main()
        progress, summary = output.getvalue().split("\n", 1)
        self.assertRegex(progress, r"0%.*\r *25%.*\r *50%.*\r *75%.*\r *100%")
        self.assertNotIn("\r", summary)
        self.assertEqual((self.source / "right").read_bytes(), b"abcdefgh")

    def test_progress_disabled_on_redirection_preview_and_no_changes(self):
        write_file(self.source, "data", b"abc")
        command = ["sync.py", "sync", str(self.source), str(self.target)]
        for stream, flags in ((TerminalOutput(), ["--dry-run"]), (StringIO(), []), (TerminalOutput(), [])):
            with patch.object(sys, "argv", command + flags), patch("sys.stdout", stream):
                sync.main()
            self.assertNotIn("\r", stream.getvalue())
            self.assertNotIn("ETA", stream.getvalue())

    def test_progress_clears_failed_sync_without_claiming_success(self):
        write_file(self.source, "data", b"abc")
        with (
            patch("sys.stdout", TerminalOutput()) as output,
            patch("sync.save_state", side_effect=OSError("disk full")),
            self.assertRaisesRegex(OSError, "disk full"), sync.terminal_progress() as meter,
        ):
            sync.sync_directories(self.source, self.target, meter=meter)
        self.assertNotIn("100%", output.getvalue())
        self.assertRegex(output.getvalue(), r"\r +\r$")

    def test_progress_watch_finishes_line_before_summary(self):
        write_file(self.source, "data", b"abc")
        with patch("sys.stdout", TerminalOutput()) as output, patch("sync.time.sleep", side_effect=KeyboardInterrupt):
            sync.watch_directories(self.source, self.target)
        self.assertEqual(output.getvalue().count("100%"), 1)
        self.assertIn("ETA 00:00:00\n", output.getvalue())

    def test_scan_recurses_and_reports_relative_paths_sizes_and_mtimes(self):
        hidden = write_file(self.source, ".hidden", b"")
        nested = write_file(self.source, "docs/archive/笔记.txt", "你好".encode(), LATER_NS)
        (self.source / "empty").mkdir()

        self.assertEqual(list(sync.scan_directory(self.source)), [
            sync.FileInfo(".hidden", 0, hidden.stat().st_mtime_ns, mode=hidden.stat().st_mode & 0o777),
            sync.FileInfo("docs/archive/笔记.txt", 6, nested.stat().st_mtime_ns, mode=nested.stat().st_mode & 0o777),
        ])
        self.assertIn("docs/archive/笔记.txt", self.run_cli("scan", "source"))

    def test_sync_preserves_unusual_filenames_on_create_and_update(self):
        names = ["中文报告.文本", " 前面  中间 后面 .txt", "👩🏽‍💻🚀.bin", ".env", ".txt"]
        for version, mtime in (("first", MTIME_NS), ("later", LATER_NS)):
            for name in names:
                write_file(self.source, name, f"{version}:{name}".encode(), mtime)
            self.run_cli("sync", "source", "target", "--no-config")
            self.assertCountEqual((entry.name for entry in self.target.iterdir()), [*names, sync.STATE_DIR])
            for name in names:
                with self.subTest(name=name, version=version):
                    self.assertEqual((self.target / name).read_bytes(), (self.source / name).read_bytes())
            self.assertEqual(sync.compare_directories(self.source, self.target, checksum=True),
                             sync.DirectoryDiff([], [], []))

    def test_max_length_filenames_keep_distinct_conflict_copies(self):
        limit = os.pathconf(self.target, "PC_NAME_MAX") if hasattr(os, "pathconf") else 255
        if limit < 80:
            self.skipTest("文件系统没有可用的文件名长度上限")
        count, padding = divmod(limit - 4, len(os.fsencode("长")))
        names = ["x" * (limit - 5) + ending for ending in ("a.txt", "b.txt")]
        names += ["长" * count + "x" * padding + ".txt", "." + "e" * (limit - 1), "a." + "z" * (limit - 2)]
        for name in names:
            write_file(self.source, name, b"base")
        sync.sync_directories(self.source, self.target)
        self.assertCountEqual((entry.name for entry in self.target.iterdir()), [*names, sync.STATE_DIR])
        for name in names:
            self.assertEqual((self.target / name).read_bytes(), b"base")
            write_file(self.source, name, b"source", LATER_NS)
            write_file(self.target, name, name.encode(), LATER_NS)
        result = sync.sync_directories(self.source, self.target)
        for name in names:
            with self.subTest(name=name):
                backup = self.target / result.conflict_copies[name]
                self.assertLessEqual(len(os.fsencode(backup.name)), limit)
                self.assertEqual(backup.read_bytes(), name.encode())
                self.assertEqual((self.target / name).read_bytes(), (self.source / name).read_bytes())
        self.assertEqual(sync.sync_directories(self.source, self.target, checksum=True, delete=True),
                         sync.DirectoryDiff([], [], []))

    def make_link(self, path, text, *, directory=False):
        try:
            path.symlink_to(text, target_is_directory=directory)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")

    def test_scan_lists_symlinks_without_descending_into_directory_loops(self):
        write_file(self.source, "data", b"contents")
        self.make_link(self.source / "alias", "data")
        self.make_link(self.source / "loop", ".", directory=True)
        entries = list(sync.scan_directory(self.source))
        self.assertEqual([(entry.path, entry.link_target) for entry in entries],
                         [("alias", "data"), ("data", None), ("loop", ".")])
        self.assertIn("alias → data", self.run_cli("scan", "source"))

    def test_sync_symlinks_preserves_raw_targets_including_dangling_and_external(self):
        outside = write_file(self.root, "external/private", b"not copied")
        self.make_link(self.source / "absolute", outside)
        self.make_link(self.source / "relative", "../external/./private")
        self.make_link(self.source / "folder", outside.parent, directory=True)
        self.make_link(self.source / "broken", "../missing/child")
        self.make_link(self.source / "loop", "loop")
        names = ["absolute", "broken", "folder", "loop", "relative"]
        preview = sync.sync_directories(self.source, self.target, dry_run=True)
        self.assertEqual(preview.added, names)
        self.assertEqual(list(self.target.iterdir()), [])
        with patch("sync.sha256_file", side_effect=AssertionError("不能读取链接指向的文件")):
            result = sync.sync_directories(self.source, self.target, checksum=True)
            self.assertEqual(result.bytes_written, 0)
            for name in names:
                self.assertTrue((self.target / name).is_symlink())
                self.assertEqual(os.readlink(self.target / name), os.readlink(self.source / name))
            self.assertEqual(sync.sync_directories(self.source, self.target), sync.DirectoryDiff([], [], []))
            self.assertEqual(sync.compare_directories(self.source, self.target, checksum=True), sync.DirectoryDiff([], [], []))

    def test_symlink_watch_detects_retarget_but_not_external_content(self):
        external = write_file(self.root, "one", b"old")
        link = self.source / "alias"
        self.make_link(link, "../one")
        initial = sync.source_snapshot(self.source, True)
        external.write_bytes(b"changed")
        self.assertEqual(initial, sync.source_snapshot(self.source, True))

        def retarget(interval):
            if os.readlink(link) == "../two":
                raise KeyboardInterrupt
            link.unlink()
            self.make_link(link, "../two")

        with patch("sync.time.sleep", side_effect=retarget), patch("sys.stdout", StringIO()):
            sync.watch_directories(self.source, self.target, checksum=True, debounce=0)
        self.assertEqual(os.readlink(self.target / "alias"), "../two")
        self.assertEqual(external.read_bytes(), b"changed")

    def test_symlink_delete_and_ignore_never_touch_external_files(self):
        outside = write_file(self.root, "outside/data", b"safe")
        write_file(self.source, ".syncignore", b"*.tmp\n")
        self.make_link(self.source / "skip.tmp", outside)
        self.make_link(self.source / "folder", outside.parent, directory=True)
        self.make_link(self.source / "dangling", "missing")
        sync.sync_directories(self.source, self.target)
        self.assertFalse(os.path.lexists(self.target / "skip.tmp"))
        for name in ("folder", "dangling"):
            (self.source / name).unlink()
        sync.sync_directories(self.source, self.target, delete=True, dry_run=True)
        self.assertTrue((self.target / "dangling").is_symlink())
        sync.sync_directories(self.source, self.target, delete=True)
        for name in ("folder", "dangling"):
            self.assertFalse(os.path.lexists(self.target / name))
        self.assertEqual(outside.read_bytes(), b"safe")

    def test_two_way_symlink_changes_and_conflict_copy_preserve_link_text(self):
        left, right = self.source / "link", self.target / "link"
        self.make_link(right, "original")
        sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(os.readlink(left), "original")
        right.unlink()
        self.make_link(right, "reverse")
        sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(os.readlink(left), "reverse")
        for path, text in ((left, "mine"), (right, "yours")):
            path.unlink()
            self.make_link(path, text)
        result = sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(os.readlink(right), "mine")
        self.assertEqual(os.readlink(self.target / result.conflict_copies["link"]), "yours")
        self.assertEqual(sync.compare_directories(self.source, self.target, two_way=True), sync.DirectoryDiff([], [], []))

    def test_failed_symlink_replacement_preserves_old_link_and_state(self):
        link = self.source / "link"
        self.make_link(link, "old")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        baseline = state.read_bytes()
        link.unlink()
        self.make_link(link, "new")
        with patch("sync.os.replace", side_effect=OSError("busy")), self.assertRaisesRegex(OSError, "busy"):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(os.readlink(self.target / "link"), "old")
        self.assertEqual(state.read_bytes(), baseline)
        self.assertCountEqual(self.target.iterdir(), [self.target / "link", state.parent])

    @contextmanager
    def push_receiver(self):
        child = (
            "import sys, sync; from pathlib import Path; "
            "sync.receive_push(Path(sys.argv[1]), sys.stdin.buffer, sys.stdout.buffer)"
        )
        with subprocess.Popen(
            [sys.executable, "-c", child, str(self.target)], cwd=SCRIPT.parent,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as receiver:
            try:
                yield receiver.stdout, receiver.stdin
                receiver.stdin.close()
                receiver.wait(timeout=5)
                errors = receiver.stderr.read()
            finally:
                if receiver.poll() is None:
                    receiver.kill()
        self.assertEqual(receiver.returncode, 0, errors)

    def test_push_to_receiver_process_streams_tree_and_preserves_extra_files(self):
        data = bytes(range(256)) * 800 + b"tail"
        source = write_file(self.source, "子目录/data.bin", data, LATER_NS)
        write_file(self.source, "empty", b"")
        (self.source / "empty-dir/nested").mkdir(parents=True)
        rules = write_file(self.source, ".syncignore", b"*.tmp\n")
        write_file(self.source, "hidden.tmp", b"ignored")
        target = write_file(self.target, "子目录/data.bin", b"old")
        extra = write_file(self.target, "extra", b"keep")
        with self.push_receiver() as (reader, writer):
            result = sync.send_push(self.source, reader, writer)
        self.assertEqual(result, (3, len(data) + rules.stat().st_size))
        self.assertEqual(target.read_bytes(), data)
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertEqual((self.target / "empty").read_bytes(), b"")
        self.assertTrue((self.target / "empty-dir/nested").is_dir())
        self.assertFalse((self.target / "hidden.tmp").exists())
        self.assertEqual(extra.read_bytes(), b"keep")

    @unittest.skipUnless(os.name == "posix", "需要 POSIX 权限位")
    def test_permissions_push_preserves_modes_for_small_and_resumed_files(self):
        block = sync.DEFAULT_BLOCK_SIZE
        small = write_file(self.source, "run", b"#!/bin/sh\n")
        large = write_file(self.source, "large", b"A" * block + b"tail")
        small.chmod(0o551)
        large.chmod(0o750)
        for name in ("run", "large"):
            write_file(self.target, name, b"old").chmod(0o444)
        self.interrupt_push(large, block)
        with self.push_receiver() as (reader, writer):
            self.assertEqual(sync.send_push(self.source, reader, writer), (2, small.stat().st_size + 4))
        for source in (small, large):
            target = self.target / source.name
            self.assertEqual(target.read_bytes(), source.read_bytes())
            self.assertEqual(stat.S_IMODE(target.stat().st_mode), stat.S_IMODE(source.stat().st_mode))

    def test_permissions_push_rejects_invalid_or_privileged_modes(self):
        target = write_file(self.target, "data", b"original")
        for mode in (True, -1, 0o4755, "755", None):
            with self.subTest(mode=mode):
                reply = self.push_reply(
                    {"type": "push", "version": 1},
                    {"type": "file", "path": "data", "size": 0, "mtime_ns": MTIME_NS, "mode": mode},
                    {"type": "end_file", "sha256": hashlib.sha256(b"").hexdigest()}, {"type": "done"},
                )
                self.assertEqual(reply["type"], "error")
                self.assertIn("权限", reply["message"])
                self.assertEqual(target.read_bytes(), b"original")

    def test_push_symlinks_transfer_only_link_text_and_replace_dangling_leaf(self):
        outside = write_file(self.root, "external/data", b"private")
        self.make_link(self.source / "outside", outside.parent, directory=True)
        self.make_link(self.source / "file", outside)
        self.make_link(self.source / "broken", "../missing")
        self.make_link(self.target / "broken", "old")
        with self.push_receiver() as (reader, writer):
            self.assertEqual(sync.send_push(self.source, reader, writer), (3, 0))
        for name in ("outside", "file", "broken"):
            self.assertEqual(os.readlink(self.target / name), os.readlink(self.source / name))
        self.assertEqual(outside.read_bytes(), b"private")

    def test_push_symlink_cannot_be_used_as_a_write_path(self):
        self.make_link(self.source / "probe", "missing")
        hello = {"type": "push", "version": 1}
        link = {"type": "symlink", "path": "alias", "target": str(self.source), "directory": True}
        reply = self.push_reply(hello, link, {"type": "dir", "path": "alias/escape"}, {"type": "done"})
        self.assertEqual(reply["type"], "error")
        self.assertTrue((self.target / "alias").is_symlink())
        self.assertFalse((self.source / "escape").exists())
        for fields in ({"path": "../bad"}, {"path": "alias/child"}, {"path": ".syncignore"}, {"target": ""},
                       {"target": 7}, {"target": "bad\0text"}, {"directory": 1}):
            with self.subTest(fields=fields):
                self.assertEqual(self.push_reply(hello, {**link, **fields}, {"type": "done"})["type"], "error")
        self.assertFalse(os.path.lexists(self.source / "child"))

    def interrupt_push(self, source, length):
        with self.push_receiver() as (reader, writer):
            sync._write_header(writer, "push", version=1)
            offset = sync._begin_push_file(reader, writer, source.name, sync.file_identity(source))
            self.assertEqual(offset, 0)
            with source.open("rb") as stream:
                writer.write(stream.read(length))
            writer.close()
            self.assertEqual(sync._read_header(reader)["type"], "error")

    def test_push_resumes_in_new_process_after_disconnect_mid_block(self):
        size = 8 * 1024 * 1024
        source = write_file(self.source, "large.bin", os.urandom(size), LATER_NS)
        target = write_file(self.target, "large.bin", b"original")
        checkpoint = size // 2
        self.interrupt_push(source, checkpoint + sync.DEFAULT_BLOCK_SIZE // 2)
        self.assertEqual(target.read_bytes(), b"original")
        partial, progress = sync.partial_paths(target, remote=True)
        self.assertEqual(partial.stat().st_size, checkpoint)
        self.assertTrue(progress.is_file())
        with self.push_receiver() as (reader, writer):
            self.assertEqual(sync.send_push(self.source, reader, writer), (1, size - checkpoint))
        self.assertEqual(sync.sha256_file(target), sync.sha256_file(source))
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertFalse(partial.parent.exists())

    def test_push_resume_revalidates_saved_blocks_and_source_identity(self):
        block = sync.DEFAULT_BLOCK_SIZE
        size = 3 * block + 7
        for change, skip in (("corrupt", block), ("incomplete", block), ("replaced", 0), ("lost_trailer", size)):
            with self.subTest(change=change):
                source = write_file(self.source, "data", b"A" * size)
                target = self.target / "data"
                self.interrupt_push(source, size if change == "lost_trailer" else 2 * block)
                self.assertFalse(target.exists())
                partial, progress = sync.partial_paths(target, remote=True)
                if change == "corrupt":
                    with partial.open("r+b") as stream:
                        stream.seek(block + 3)
                        stream.write(b"!")
                elif change == "incomplete":
                    with progress.open("r+b") as stream:
                        stream.truncate(progress.stat().st_size - 1)
                elif change == "replaced":
                    write_file(self.source, "replacement", b"B" * size).replace(source)
                with self.push_receiver() as (reader, writer):
                    self.assertEqual(sync.send_push(self.source, reader, writer), (1, size - skip))
                self.assertEqual(target.read_bytes(), source.read_bytes())
                self.assertFalse(partial.parent.exists())
                target.unlink()

    def test_push_resume_rejects_bad_hash_and_restarts_without_overwriting_target(self):
        data = b"abc" * sync.DEFAULT_BLOCK_SIZE
        source = write_file(self.source, "data", data)
        target = write_file(self.target, "data", b"original")
        with self.push_receiver() as (reader, writer):
            sync._write_header(writer, "push", version=1)
            self.assertEqual(sync._begin_push_file(reader, writer, "data", sync.file_identity(source)), 0)
            writer.write(data)
            sync._write_header(writer, "end_file", sha256="0" * 64)
            writer.flush()
            self.assertEqual(sync._read_header(reader)["type"], "error")
        self.assertEqual(target.read_bytes(), b"original")
        with self.push_receiver() as (reader, writer):
            self.assertEqual(sync.send_push(self.source, reader, writer), (1, len(data)))
        self.assertEqual(target.read_bytes(), data)

    def test_push_shrunk_source_discards_only_remote_checkpoint(self):
        source = write_file(self.source, "data", b"A" * (2 * sync.DEFAULT_BLOCK_SIZE))
        target = self.target / "data"
        self.interrupt_push(source, sync.DEFAULT_BLOCK_SIZE)
        local = sync.partial_paths(target)
        for path in local:
            path.write_bytes(b"local")
        source.write_bytes(b"small")
        with self.push_receiver() as (reader, writer):
            self.assertEqual(sync.send_push(self.source, reader, writer), (1, 5))
        self.assertEqual(target.read_bytes(), b"small")
        self.assertCountEqual((self.target / sync.PARTIAL_DIR).iterdir(), local)
        for path in local:
            self.assertEqual(path.read_bytes(), b"local")

    def test_push_rejects_invalid_resume_offsets(self):
        size = sync.DEFAULT_BLOCK_SIZE + 1
        write_file(self.source, "data", b"A" * size)
        for offset in (-1, 1, True, size + 1, "0"):
            reply = BytesIO()
            sync._write_header(reply, "resume", offset=offset)
            reply.seek(0)
            with self.subTest(offset=offset), self.assertRaisesRegex(ValueError, "续传偏移"):
                sync.send_push(self.source, reply, BytesIO())

    def test_push_resume_rejects_symlink_staging_directory(self):
        try:
            (self.target / sync.PARTIAL_DIR).symlink_to(self.source, target_is_directory=True)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        reply = self.push_reply(
            {"type": "push", "version": 1},
            {"type": "resume_file", "path": "data", "size": 100000, "mtime_ns": MTIME_NS, "source_id": "0" * 64},
        )
        self.assertEqual(reply["type"], "error")
        self.assertEqual(list(self.source.iterdir()), [])

    @contextmanager
    def push_server(self, workers, *, log=sync.NO_LOG, **history_options):
        incoming = Queue()

        def channel(read_fd, write_fd):
            connection = MagicMock(spec=socket.socket)
            connection.__enter__.return_value = connection
            streams = {"rb": os.fdopen(read_fd, "rb"), "wb": os.fdopen(write_fd, "wb")}
            connection.makefile.side_effect = streams.__getitem__
            return connection

        def connect(address, timeout):
            request, upload = os.pipe()
            reply, download = os.pipe()
            incoming.put(channel(request, download))
            return channel(reply, upload)

        def accept():
            peer = incoming.get(timeout=10)
            if peer is None:
                raise KeyboardInterrupt
            return peer, None

        with (
            patch("sync.socket.create_server") as listen,
            patch("sync.socket.create_connection", side_effect=connect) as dial,
            patch("sys.stdout", StringIO()),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            listener = listen.return_value.__enter__.return_value
            listener.getsockname.return_value = ("localhost", 8765)
            listener.accept.side_effect = accept
            server = pool.submit(sync.serve, self.target, "localhost", 8765, workers, log=log, **history_options)
            try:
                yield dial
            finally:
                incoming.put(None)
                server.result(timeout=10)

    def test_log_push_workers_distinguish_confirmed_files_from_rejected_batch(self):
        upload = self.root / "push.log"
        download = self.root / "serve.log"
        write_file(self.source, "good", b"text")
        write_file(self.source, "bad", b"text")
        (self.target / "bad").mkdir()
        with (
            closing(sync.SyncLog(download)) as server_log, self.push_server(2, log=server_log),
            closing(sync.SyncLog(upload)) as client_log, self.assertRaisesRegex(OSError, "服务端拒绝推送"),
        ):
            sync.push_directory(self.source, "localhost", 8765, workers=2, log=client_log)
        for path, rejected in ((upload, "unconfirmed"), (download, "failed")):
            self.assertCountEqual([(event["file"], event["result"]) for event in self.read_events(path)],
                                  [("good", "success"), ("bad", rejected)])

    def test_push_parallel_resumes_in_shared_directory_and_preserves_state(self):
        write_file(self.source, "small", b"data")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        baseline = state.read_bytes()
        block = sync.DEFAULT_BLOCK_SIZE
        first = write_file(self.source, "first", b"A" * (2 * block + 1))
        second = write_file(self.source, "second", b"B" * (2 * block + 2))
        self.interrupt_push(first, block + 10)
        self.interrupt_push(second, block)
        (self.source / "empty/nested").mkdir(parents=True)
        ready = Barrier(2, timeout=4)
        begin = sync._begin_push_file

        def begin_together(reader, writer, name, version):
            offset = begin(reader, writer, name, version)
            if version["size"] > block:
                ready.wait()
            return offset

        with (
            self.push_server(2) as dial,
            patch("sync._begin_push_file", begin_together),
            patch("sync._plan_push", wraps=sync._plan_push) as plan,
            patch("sys.stdout", TerminalOutput()) as output, sync.terminal_progress() as meter,
        ):
            result = sync.push_directory(self.source, "localhost", 8765, workers=2, meter=meter)
            plan.assert_called_once_with(self.source, exclude=())
            self.assertEqual(dial.call_count, 2)
        self.assertEqual(result, (3, 2 * block + 7))
        self.assertEqual(meter.done, meter.total)
        self.assertEqual(meter.processed, result[1])
        self.assertEqual(output.getvalue().count("100%"), 1)
        for path in (first, second, self.source / "small"):
            self.assertEqual((self.target / path.name).read_bytes(), path.read_bytes())
        self.assertTrue((self.target / "empty/nested").is_dir())
        self.assertFalse((self.target / sync.PARTIAL_DIR).exists())
        self.assertEqual(state.read_bytes(), baseline)

    def test_push_workers_handle_empty_tree_and_serial_mode(self):
        (self.source / "empty").mkdir()
        with self.push_server(1) as dial:
            self.assertEqual(sync.push_directory(self.source, "localhost", 8765), (0, 0))
            self.assertTrue((self.target / "empty").is_dir())
            for index in range(4):
                write_file(self.source, f"nested/{index}", b"abc")
            self.assertEqual(sync.push_directory(self.source, "localhost", 8765, workers=1), (4, 12))
            self.assertEqual(dial.call_count, 2)

    def test_push_worker_failure_is_not_reported_as_success(self):
        write_file(self.source, "bad", b"bad")
        write_file(self.source, "good", b"data")
        (self.target / "bad").mkdir()
        with self.push_server(2) as dial, self.assertRaisesRegex(OSError, "服务端拒绝推送"):
            sync.push_directory(self.source, "localhost", 8765, workers=4)
        self.assertEqual(dial.call_count, 2)
        self.assertTrue((self.target / "bad").is_dir())

    def test_push_rejects_invalid_worker_counts_before_io(self):
        for workers in (0, -1, sync.MAX_WORKERS + 1, True, 1.5):
            for command in (sync.push_directory, sync.serve):
                with self.subTest(workers=workers, command=command), self.assertRaisesRegex(ValueError, "--workers"):
                    command(self.source, "localhost", 8765, workers=workers)

    def test_push_rate_limit_cli_units_and_invalid_rates(self):
        parser = sync.build_parser()
        command = ["push", str(self.source)]
        self.assertIsNone(parser.parse_args(command).rate_limit)
        for value, expected in (("1MB/s", 1_000_000), ("0.5MiB/s", 524288), ("128KB/s", 128000), ("4096", 4096)):
            with self.subTest(value=value):
                self.assertEqual(parser.parse_args(command + ["--rate-limit", value]).rate_limit, expected)
        for value in ("0", "-1MB/s", "nan", "1MB/min", "0.1B/s"):
            with self.subTest(value=value), patch("sys.stderr", StringIO()), self.assertRaises(SystemExit):
                parser.parse_args(command + ["--rate-limit", value])
        for rate in (0, -1, True, float("inf")):
            with self.subTest(rate=rate), self.assertRaisesRegex(ValueError, "--rate-limit"):
                sync.push_directory(self.source, "localhost", 8765, rate_limit=rate)

    def test_push_rate_limit_shares_reservations_across_workers(self):
        for index in range(4):
            write_file(self.source, str(index), b"a" * 20_000)
        with (
            self.push_server(4) as dial,
            patch("sync.time.monotonic", return_value=0), patch("sync.time.sleep") as sleep,
        ):
            result = sync.push_directory(self.source, "localhost", 8765, workers=4, rate_limit=100_000)
        self.assertEqual(result, (4, 80_000))
        self.assertEqual(dial.call_count, 4)
        last_reservation = max(call.args[0] for call in sleep.call_args_list)
        self.assertGreater(last_reservation, 0.8)
        self.assertLess(last_reservation, 0.82)

    def test_push_rate_limit_counts_only_wire_bytes_on_resume(self):
        block = sync.DEFAULT_BLOCK_SIZE
        write_file(self.source, "data", b"A" * block + b"B" * block)
        replies, sent = BytesIO(), BytesIO()
        sync._write_header(replies, "resume", offset=block)
        sync._write_header(replies, "ok", files=1, bytes=2 * block)
        replies.seek(0)
        clock = 0.0

        def advance(seconds):
            nonlocal clock
            self.assertLessEqual(seconds, 0.010001)
            clock += seconds

        with patch("sync.time.monotonic", lambda: clock), patch("sync.time.sleep", advance):
            result = sync.send_push(self.source, replies, sent, rate_limit=100_000)
        self.assertEqual(result, (1, block))
        self.assertAlmostEqual(clock, len(sent.getvalue()) / 100_000)
        self.assertIn(b"B" * block, sent.getvalue())

    def test_push_rate_limit_caps_credit_after_idle_time(self):
        with patch("sync.time.monotonic", return_value=0) as clock, patch("sync.time.sleep") as sleep:
            bucket = sync.TokenBucket(100_000)
            clock.return_value = 60
            bucket.acquire(1000)
            sleep.assert_not_called()
            bucket.acquire(1000)
            sleep.assert_called_once_with(0.01)

    def test_push_tcp_cli_serves_multiple_connections(self):
        try:
            with socket.create_server(("127.0.0.1", 0)):
                pass
        except PermissionError:
            self.skipTest("当前环境禁止本机 TCP 监听")
        with subprocess.Popen(
            [sys.executable, str(SCRIPT), "serve", "target", "--port", "0", "--workers", "2"], cwd=self.root,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as server:
            try:
                address = server.stdout.readline().split()[1]
                host, port = address.rsplit(":", 1)
                self.assertEqual(host, "127.0.0.1")
                write_file(self.source, "other", b"second file")
                for data in (b"a" * (sync.DEFAULT_BLOCK_SIZE + 1), b"updated"):
                    write_file(self.source, "nested/data", data)
                    output = self.run_cli("push", "source", host, "--port", port, "--workers", "2")
                    self.assertIn("推送完成：2 个文件", output)
                    self.assertEqual((self.target / "nested/data").read_bytes(), data)
            finally:
                if server.poll() is None:
                    server.kill()

    def push_reply(self, *frames):
        class FragmentedStream(BytesIO):
            def read(self, size):
                return super().read(min(3, size))

        request = FragmentedStream()
        for frame in frames:
            if isinstance(frame, bytes):
                request.write(frame)
            else:
                payload = json.dumps(frame, ensure_ascii=False).encode("utf-8")
                request.write(len(payload).to_bytes(4, "big") + payload)
        request.seek(0)
        reply = BytesIO()
        sync.receive_push(self.target, request, reply)
        reply.seek(0)
        return sync._read_header(reply)

    def test_push_handles_fragmented_headers_and_binary_content(self):
        data = b"\x00\xff\x00\x05{abc}"
        reply = self.push_reply(
            {"type": "push", "version": 1},
            {"type": "file", "path": "子目录/data", "size": len(data), "mtime_ns": MTIME_NS}, data,
            {"type": "end_file", "sha256": hashlib.sha256(data).hexdigest()}, {"type": "done"},
        )
        self.assertEqual(reply, {"type": "ok", "files": 1, "bytes": len(data)})
        self.assertEqual((self.target / "子目录/data").read_bytes(), data)

    def test_push_rejects_invalid_frames_and_versions(self):
        for frame in (b"\0\0", b"\0\0\0\0", b"\0\0\0\x01{", b"\0\0\0\x02[]",
                      (sync.MAX_HEADER_SIZE + 1).to_bytes(4, "big"), {"type": "push", "version": 2}):
            with self.subTest(frame=frame):
                self.assertEqual(self.push_reply(frame, {"type": "done"})["type"], "error")

    def test_push_rejects_unsafe_and_reserved_paths(self):
        for name in ("", "../outside", str(self.root / "outside"), "a/../b", "a//b", "C:/test", "a\\b",
                     ".sync-state/bad", "nested/.sync-partials", ".sync-history/doc/old", "./test", "a\0b"):
            with self.subTest(name=name):
                reply = self.push_reply({"type": "push", "version": 1}, {"type": "dir", "path": name}, {"type": "done"})
                self.assertEqual(reply["type"], "error")
        self.assertFalse((self.root / "outside").exists())
        self.assertEqual(list(self.target.iterdir()), [])

    def test_push_rejects_file_traversal_and_absolute_paths_before_writing(self):
        self.target = self.target / "inbox"
        self.target.mkdir()
        outside = write_file(self.root, "outside/protected.txt", b"original")
        data = b"replacement"
        for name in ("../../outside/protected.txt", "sub/../inside.txt", "..\\..\\outside\\protected.txt",
                     outside.as_posix(), (self.target / "inside.txt").as_posix(), "C:/outside/protected.txt"):
            with self.subTest(name=name), patch("sync.NamedTemporaryFile") as temporary:
                reply = self.push_reply(
                    {"type": "push", "version": 1},
                    {"type": "file", "path": name, "size": len(data), "mtime_ns": MTIME_NS}, data,
                    {"type": "end_file", "sha256": hashlib.sha256(data).hexdigest()}, {"type": "done"},
                )
                self.assertEqual(reply["type"], "error")
                temporary.assert_not_called()
                self.assertEqual(outside.read_bytes(), b"original")
                self.assertEqual(list(self.target.iterdir()), [])

    def test_push_allows_double_dots_within_a_name(self):
        reply = self.push_reply(
            {"type": "push", "version": 1}, {"type": "dir", "path": "docs/v1..v2"}, {"type": "done"},
        )
        self.assertEqual(reply["type"], "ok")
        self.assertTrue((self.target / "docs/v1..v2").is_dir())

    def test_push_rejects_symlink_parent(self):
        try:
            (self.target / "alias").symlink_to(self.source, target_is_directory=True)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        reply = self.push_reply({"type": "push", "version": 1}, {"type": "dir", "path": "alias/new"}, {"type": "done"})
        self.assertEqual(reply["type"], "error")
        self.assertEqual(list(self.source.iterdir()), [])

    def test_push_failure_preserves_existing_file_and_cleans_temporary_file(self):
        old = write_file(self.target, "data", b"original")
        for size, body in ((-1, b""), (True, b"x"), (9, b"short"), (4, b"test")):
            with self.subTest(size=size):
                frames = [{"type": "push", "version": 1},
                          {"type": "file", "path": "data", "size": size, "mtime_ns": MTIME_NS}, body]
                if size == 4:
                    frames.append({"type": "end_file", "sha256": "0" * 64})
                self.assertEqual(self.push_reply(*frames)["type"], "error")
                self.assertEqual(old.read_bytes(), b"original")
                self.assertEqual(list(self.target.iterdir()), [old])

    def test_push_requires_matching_confirmation(self):
        for kind, fields in (("ok", {"files": 1, "bytes": 0}), ("error", {"message": "拒绝"})):
            reply = BytesIO()
            sync._write_header(reply, kind, **fields)
            reply.seek(0)
            with self.subTest(kind=kind), self.assertRaises((OSError, ValueError)):
                sync.send_push(self.source, reply, BytesIO())

    def test_push_source_change_withholds_file_commit(self):
        write_file(self.source, "data", b"base")
        original = write_file(self.target, "data", b"old")
        sent = BytesIO()
        read_blocks = sync.read_blocks

        def edit_during_push(stream, block_size, remaining):
            yield from read_blocks(stream, block_size, remaining)
            write_file(self.source, "data", b"edit", LATER_NS)

        with patch("sync.read_blocks", side_effect=edit_during_push), self.assertRaises(sync.SourceChangedError):
            sync.send_push(self.source, BytesIO(), sent)
        self.assertEqual(self.push_reply(sent.getvalue())["type"], "error")
        self.assertEqual(original.read_bytes(), b"old")
        self.assertEqual(list(self.target.iterdir()), [original])

    def test_exclude_cli_merges_rules_for_scan_diff_sync_and_verify_only_for_this_run(self):
        config = write_file(self.source, ".syncignore", b"*.log\n")
        for name in ("skip.log", "nested/cache.tmp", "build/out", "docs/draft.md", "docs/deep/draft.md", "keep"):
            write_file(self.source, name, name.encode())
        flags = ["--exclude", "*.tmp", "--exclude", "build/", "--exclude", "docs/*.md"]
        for command in (("scan", "source"), ("diff", "source", "target"), ("sync", "source", "target", "--dry-run")):
            with self.subTest(command=command):
                output = self.run_cli(*command, *flags)
                self.assertIn("docs/deep/draft.md", output)
                for hidden in ("skip.log", "cache.tmp", "build/", "docs/draft.md"):
                    self.assertNotIn(hidden, output)
        self.assertEqual(list(self.target.iterdir()), [])
        self.run_cli("sync", "source", "target", *flags)
        self.assertIn("校验通过", self.run_cli("verify", "source", "target", *flags))
        self.assertFalse((self.target / "build").exists())
        self.assertFalse((self.target / "nested/cache.tmp").exists())
        self.assertFalse((self.target / "docs/draft.md").exists())
        self.assertEqual(config.read_bytes(), b"*.log\n")
        self.assertEqual((self.target / ".syncignore").read_bytes(), config.read_bytes())
        self.run_cli("sync", "source", "target")
        self.assertTrue((self.target / "nested/cache.tmp").is_file())
        self.assertTrue((self.target / "build/out").is_file())
        self.assertFalse((self.target / "skip.log").exists())

    def test_exclude_protects_target_from_delete_rename_and_overwrite(self):
        write_file(self.source, "base", b"base")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "new", b"same")
        write_file(self.source, "edit.tmp", b"new")
        original = write_file(self.target, "edit.tmp", b"old")
        protected = write_file(self.target, "cache/old", b"same")
        extra = write_file(self.target, "extra", b"remove")
        self.run_cli("sync", "source", "target", "--delete", "--conflict", "source",
                     "--exclude", "*.tmp", "--exclude", "cache/")
        self.assertFalse(extra.exists())
        self.assertEqual(original.read_bytes(), b"old")
        self.assertEqual(protected.read_bytes(), b"same")
        self.assertEqual((self.target / "new").read_bytes(), b"same")
        self.assertFalse((self.source / ".syncignore").exists())

    def test_exclude_two_way_watch_ignores_changes_on_both_sides(self):
        source = write_file(self.source, "left.tmp", b"original")
        target = write_file(self.target, "right.tmp", b"original")

        def edit_once(interval):
            if source.read_bytes() == b"edited":
                raise KeyboardInterrupt
            source.write_bytes(b"edited")
            target.write_bytes(b"edited")

        command = ["sync.py", "watch", str(self.source), str(self.target), "--two-way", "--debounce", "0",
                   "--exclude", "*.tmp", "--no-config"]
        with (patch.object(sys, "argv", command), patch("sync.time.sleep", side_effect=edit_once),
              patch("sys.stdout", StringIO()) as output):
            sync.main()
        self.assertEqual(output.getvalue().count("同步完成"), 1)
        self.assertFalse((self.target / source.name).exists())
        self.assertFalse((self.source / target.name).exists())

    def test_exclude_config_accepts_patterns_and_cli_overrides_them(self):
        config = write_file(self.root, "sync.json", b'{"scan":{"exclude":["*.tmp", "build/"]}}')
        for name in ("local.tmp", "build/out", "visible"):
            write_file(self.source, name, b"data")
        output = self.run_cli("scan", "source")
        self.assertNotIn("local.tmp", output)
        self.assertNotIn("build/out", output)
        self.assertIn("visible", output)
        output = self.run_cli("scan", "source", "--exclude", "visible")
        self.assertIn("local.tmp", output)
        self.assertNotIn("visible", output)
        config.write_bytes(b'{"exclude": [1]}')
        self.assert_cli_error(2, ["scan", self.source, "--config", config], "exclude", "字符串数组")

    def test_exclude_push_skips_cli_and_file_patterns(self):
        write_file(self.source, ".syncignore", b"*.log\n")
        for name in ("run.log", "local.tmp", "private/data", "public"):
            write_file(self.source, name, b"data")
        command = ["sync.py", "push", str(self.source), "--exclude", "*.tmp", "--exclude", "private/", "--no-config"]
        with self.push_server(2), patch.object(sys, "argv", command):
            sync.main()
        self.assertCountEqual(self.target.iterdir(), [self.target / ".syncignore", self.target / "public"])

    def test_ignore_globs_and_literal_names_match_at_any_depth(self):
        write_file(self.source, ".syncignore", b"  # local files\n\n *.log  \n~$*\n*.sw?\n.DS_Store\n")
        for name in ("run.log", "nested/debug.log", "nested/~$draft", ".note.swp", "docs/.DS_Store"):
            write_file(self.source, name, b"ignored")
        for name in ("app.log.txt", "nested/report.txt", "note.swpp"):
            write_file(self.source, name, b"keep")
        entries = [entry.path for entry in sync.scan_directory(self.source)]
        self.assertEqual(entries, [".syncignore", "app.log.txt", "nested/report.txt", "note.swpp"])
        output = self.run_cli("scan", "source")
        self.assertIn("nested/report.txt", output)
        self.assertIn(".syncignore", output)
        self.assertNotIn("debug.log", output)

    def test_ignore_directory_rules_prune_subtrees_but_keep_same_named_files(self):
        write_file(self.source, ".syncignore", b"build/\ncache-*/\n")
        write_file(self.source, "build/deep/file", b"ignored")
        write_file(self.source, "lib/build/other", b"ignored")
        (self.source / "cache-1").mkdir()
        write_file(self.source, "docs/build", b"regular file")
        scandir = os.scandir

        def guarded_scandir(directory):
            self.assertNotIn(Path(directory).name, ("build", "cache-1"))
            return scandir(directory)

        with patch("sync.os.scandir", guarded_scandir):
            result = sync.sync_directories(self.source, self.target)
        self.assertEqual(result.added, [".syncignore", "docs/build"])
        self.assertEqual(result.added_dirs, ["docs", "lib"])
        self.assertEqual((self.target / "docs/build").read_bytes(), b"regular file")
        self.assertFalse((self.target / "build").exists())

    def test_ignore_relative_patterns_are_rooted_and_wildcards_do_not_cross_slashes(self):
        write_file(self.source, ".syncignore", b"/local.txt\ndocs/*.tmp\nassets/raw/\n")
        for name in ("local.txt", "docs/draft.tmp", "assets/raw/data"):
            write_file(self.source, name, b"ignored")
        kept = ["docs/deep/draft.tmp", "other/assets/raw/data", "other/docs/draft.tmp", "other/local.txt"]
        for name in kept:
            write_file(self.source, name, b"keep")
        self.assertEqual(sync.compare_directories(self.source, self.target).added, [".syncignore", *kept])

    def test_ignore_protects_target_from_delete_rename_and_overwrite(self):
        rules = write_file(self.source, ".syncignore", b"*.log\nbuild/\n")
        write_file(self.source, "new.txt", b"same")
        write_file(self.source, "run.log", b"changed")
        config = write_file(self.target, ".syncignore", b"*.txt\n")
        old = write_file(self.target, "old.log", b"same")
        log = write_file(self.target, "run.log", b"original")
        built = write_file(self.target, "build/output", b"keep")
        extra = write_file(self.target, "extra.txt", b"remove")
        with patch("sync.sha256_file", side_effect=AssertionError("忽略项不应参与哈希")):
            diff = sync.compare_directories(self.source, self.target, checksum=True)
        self.assertEqual(diff, sync.DirectoryDiff(["new.txt"], [], ["extra.txt"], conflicts=[".syncignore"]))
        output = self.run_cli("sync", "source", "target", "--delete", "--checksum")
        self.assertNotIn(".log", output)
        self.assertEqual((self.target / "new.txt").read_bytes(), b"same")
        self.assertEqual(config.read_bytes(), rules.read_bytes())
        self.assertEqual(old.read_bytes(), b"same")
        self.assertEqual(log.read_bytes(), b"original")
        self.assertEqual(built.read_bytes(), b"keep")
        self.assertFalse(extra.exists())

    def test_ignore_config_syncs_even_when_it_matches_its_own_rules(self):
        config = write_file(self.source, ".syncignore", b".syncignore\n*\n")
        write_file(self.source, "ignored.txt", b"skip")
        existing = write_file(self.target, "local.txt", b"keep")
        target_config = self.target / ".syncignore"
        preview = sync.sync_directories(self.source, self.target, delete=True, dry_run=True)
        self.assertEqual(preview, sync.DirectoryDiff([".syncignore"], [], []))
        self.assertFalse(target_config.exists())
        sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(target_config.read_bytes(), config.read_bytes())
        self.assertEqual(existing.read_bytes(), b"keep")
        self.assertFalse((self.target / "ignored.txt").exists())
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_ignore_config_same_size_and_mtime_uses_source_rules_even_in_fast_mode(self):
        config = write_file(self.source, ".syncignore", b"*.log\n")
        target_config = write_file(self.target, ".syncignore", b"*.tmp\n")
        ignored = write_file(self.target, "nested/keep.log", b"local")
        extra = write_file(self.target, "remove.tmp", b"extra")
        preview = self.run_cli("sync", "source", "target", "--dry-run", "--delete")
        self.assertIn(".syncignore", preview)
        self.assertNotIn("keep.log", preview)
        self.assertEqual(target_config.read_bytes(), b"*.tmp\n")
        result = sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(result.conflicts, [".syncignore", "remove.tmp"])
        self.assertEqual((self.target / result.conflict_copies["remove.tmp"]).read_bytes(), b"extra")
        self.assertEqual(target_config.read_bytes(), config.read_bytes())
        self.assertEqual(ignored.read_bytes(), b"local")
        self.assertFalse(extra.exists())

    def test_ignore_rules_changed_during_sync_stop_stale_deletions(self):
        config = write_file(self.source, ".syncignore", b"*.tmp\n")
        write_file(self.source, "data", b"update")
        protected = write_file(self.target, "local.log", b"keep")
        transfer = sync.transfer_file

        def change_rules(source, *args, **kwargs):
            transfer(source, *args, **kwargs)
            if source.name == "data":
                config.write_bytes(b"*.log\n")

        with patch("sync.transfer_file", side_effect=change_rules):
            with self.assertRaisesRegex(sync.SourceChangedError, "忽略规则已变化"):
                sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(protected.read_bytes(), b"keep")
        sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(protected.read_bytes(), b"keep")
        self.assertEqual((self.target / ".syncignore").read_bytes(), config.read_bytes())

    def test_ignore_does_not_follow_symlink_to_config(self):
        external = write_file(self.root, "external", b"*\n")
        try:
            (self.source / ".syncignore").symlink_to(external)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        write_file(self.source, "visible", b"keep")
        self.assertEqual(sync.compare_directories(self.source, self.target).added, ["visible"])

    def test_ignore_watch_skips_ignored_edits_and_reloads_rules(self):
        config = write_file(self.source, ".syncignore", b"*.log\n")
        source = write_file(self.source, "run.log", b"ignored")
        target = self.target / "run.log"
        polls = 0

        def between_scans(interval):
            nonlocal polls
            polls += 1
            if polls == 1:
                source.write_bytes(b"latest")
            elif polls == 2:
                self.assertFalse(target.exists())
                config.write_text("*.tmp\n", encoding="utf-8")
            else:
                raise KeyboardInterrupt

        with (
            patch("sync.time.sleep", side_effect=between_scans),
            patch("sys.stdout", new_callable=StringIO) as output,
        ):
            sync.watch_directories(self.source, self.target, checksum=True, debounce=0)
        self.assertEqual(output.getvalue().count("同步完成"), 2)
        self.assertEqual(target.read_bytes(), b"latest")
        self.assertEqual((self.target / ".syncignore").read_bytes(), config.read_bytes())

    @unittest.skipUnless(os.name == "posix", "需要向子进程发送 SIGINT")
    def test_watch_cli_syncs_changes_and_exits_cleanly_on_ctrl_c(self):
        write_file(self.source, "initial", b"ready")
        with subprocess.Popen(
            [sys.executable, str(SCRIPT), "watch", "source", "target", "--interval", "0.05",
             "--debounce", "0.1", "--delete"],
            cwd=self.root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as process:
            def wait_until(condition):
                deadline = time.monotonic() + 5
                while not condition():
                    self.assertIsNone(process.poll(), "监听提前退出")
                    self.assertLess(time.monotonic(), deadline, "未及时同步")
                    time.sleep(0.01)

            try:
                wait_until(lambda: (self.target / "initial").exists())
                self.assert_cli_error(1, ["sync", self.source, self.target, "--no-config"], "正在运行", "已跳过")
                source = write_file(self.source, "nested/data", b"first")
                target = self.target / "nested/data"
                wait_until(lambda: target.exists() and target.read_bytes() == b"first")
                write_file(self.source, "nested/data", b"other", LATER_NS)
                wait_until(lambda: target.read_bytes() == b"other")
                source.unlink()
                wait_until(lambda: not target.exists())
                process.send_signal(signal.SIGINT)
                output, errors = process.communicate(timeout=5)
            finally:
                if process.poll() is None:
                    process.kill()
        self.assertEqual(process.returncode, 0, errors)
        self.assertNotIn("Traceback", errors)
        self.assertIn("已停止监听", output)

    def test_watch_debounces_ten_quick_edits_until_last_change_is_quiet(self):
        write_file(self.source, "data", b"initial")
        clock = 0.0
        edits = 0
        sync_times = []
        synchronize = sync.sync_directories

        def record_sync(*args, **kwargs):
            sync_times.append(clock)
            return synchronize(*args, **kwargs)

        def advance(delay):
            nonlocal clock, edits
            if clock >= 4:
                raise KeyboardInterrupt
            clock += delay
            if edits < 10:
                edits += 1
                write_file(self.source, "data", f"save {edits:02d}".encode(), MTIME_NS + edits * 100_000_000)

        with (
            patch("sync.time.monotonic", side_effect=lambda: clock),
            patch("sync.time.sleep", side_effect=advance),
            patch("sync.sync_directories", side_effect=record_sync),
            patch("sys.stdout", new_callable=StringIO),
        ):
            sync.watch_directories(self.source, self.target, interval=0.0625)
        self.assertEqual(edits, 10)
        self.assertEqual(sync_times, [0.0, 0.625 + 2.0])
        self.assertEqual((self.target / "data").read_bytes(), b"save 10")

    def test_watch_restarts_debounce_when_a_change_arrives_at_the_deadline(self):
        source = write_file(self.source, "data", b"initial")
        target = self.target / "data"
        delays = []

        def edit_at_deadline(delay):
            delays.append(delay)
            if len(delays) == 1:
                source.unlink()
            elif len(delays) == 2:
                write_file(self.source, "data", b"replacement")
            elif len(delays) == 3:
                self.assertEqual(target.read_bytes(), b"initial")
            else:
                raise KeyboardInterrupt

        with (
            patch("sync.time.monotonic", side_effect=[0, 1, 1.25, 1.5]),
            patch("sync.time.sleep", side_effect=edit_at_deadline),
            patch("sys.stdout", new_callable=StringIO) as output,
        ):
            sync.watch_directories(self.source, self.target, interval=1, debounce=0.25, delete=True)
        self.assertEqual(delays, [1, 0.25, 0.25, 1])
        self.assertEqual(output.getvalue().count("同步完成"), 2)
        self.assertEqual(target.read_bytes(), b"replacement")

    def test_watch_skips_idle_scans_detects_empty_dirs_and_preserves_deletions(self):
        source = write_file(self.source, "data", b"keep")
        intervals = []

        def between_scans(interval):
            intervals.append(interval)
            if len(intervals) == 1:
                write_file(self.source, f"{sync.PARTIAL_DIR}/state", b"ignored")
                write_file(self.target, "target-only", b"ignored")
            elif len(intervals) == 2:
                source.unlink()
            elif len(intervals) == 3:
                (self.source / "empty").mkdir()
            else:
                raise KeyboardInterrupt

        with (
            patch("sync.time.sleep", side_effect=between_scans),
            patch("sys.stdout", new_callable=StringIO) as output,
        ):
            sync.watch_directories(self.source, self.target, interval=0.25, debounce=0)
        self.assertEqual(intervals, [0.25] * 4)
        self.assertEqual(output.getvalue().count("同步完成"), 3)
        self.assertEqual((self.target / "data").read_bytes(), b"keep")
        self.assertTrue((self.target / "empty").is_dir())

    def test_watch_checksum_detects_edit_with_unchanged_size_and_mtime(self):
        write_file(self.source, "data", b"AAAA")

        def edit_once(interval):
            if (self.source / "data").read_bytes() == b"BBBB":
                raise KeyboardInterrupt
            write_file(self.source, "data", b"BBBB")

        with patch("sync.time.sleep", side_effect=edit_once), patch("sys.stdout", new_callable=StringIO):
            sync.watch_directories(self.source, self.target, checksum=True, debounce=0)
        self.assertEqual((self.target / "data").read_bytes(), b"BBBB")

    def test_watch_retries_an_unstable_file_on_the_next_poll(self):
        write_file(self.source, "data", b"ready")
        with (
            patch("sync.time.sleep", side_effect=[None, KeyboardInterrupt]),
            patch("sync.transfer_file", wraps=sync.transfer_file, side_effect=[sync.SourceChangedError("busy"), DEFAULT]),
            patch("sys.stdout", new_callable=StringIO),
            patch("sys.stderr", new_callable=StringIO) as errors,
        ):
            sync.watch_directories(self.source, self.target)
        self.assertIn("下次扫描重试", errors.getvalue())
        self.assertEqual((self.target / "data").read_bytes(), b"ready")

    def test_watch_preview_does_not_write_or_delete(self):
        write_file(self.source, "new", b"new")
        old = write_file(self.target, "old", b"old")
        with (
            patch("sync.time.sleep", side_effect=KeyboardInterrupt),
            patch("sys.stdout", new_callable=StringIO) as output,
        ):
            sync.watch_directories(self.source, self.target, dry_run=True, delete=True)
        self.assertIn("仅预览", output.getvalue())
        self.assertEqual(list(self.target.iterdir()), [old])

    def test_watch_rejects_invalid_intervals_before_initial_sync(self):
        write_file(self.source, "data", b"pending")
        for interval in (0, -1, float("nan"), float("inf")):
            with self.subTest(interval=interval), self.assertRaisesRegex(ValueError, "轮询间隔"):
                sync.watch_directories(self.source, self.target, interval=interval)
        self.assertEqual(list(self.target.iterdir()), [])

    def test_watch_rejects_invalid_debounce_before_initial_sync(self):
        write_file(self.source, "data", b"pending")
        for debounce in (-1, float("nan"), float("inf")):
            with self.subTest(debounce=debounce), self.assertRaisesRegex(ValueError, "防抖时间"):
                sync.watch_directories(self.source, self.target, debounce=debounce)
        self.assertEqual(list(self.target.iterdir()), [])

    def test_diff_summary_counts_all_categories_without_paths(self):
        for name in ("edited.txt", "conflict.txt"):
            write_file(self.source, name, b"base")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "edited.txt", b"updated")
        write_file(self.source, "conflict.txt", b"mine")
        write_file(self.target, "conflict.txt", b"yours")
        write_file(self.source, "docs/new.txt", b"new file")
        write_file(self.source, "skip.tmp", b"ignored")
        write_file(self.source, "renamed.txt", b"same")
        write_file(self.target, "old.txt", b"same")
        write_file(self.target, "extra.txt", b"extra")
        args = ("diff", "source", "target", "--checksum", "--exclude", "*.tmp")
        self.assertEqual(self.run_cli(*args, "--summary"),
                         "新增目录 1，新增文件 1，修改文件 1，重命名 1，目标多余 1，冲突 1\n")
        details = self.run_cli(*args)
        self.assertIn("old.txt → renamed.txt", details)
        self.assertIn("conflict.txt", details)
        self.assertFalse((self.target / "docs").exists())

    def test_diff_summary_two_way_separates_directions_and_conflicts(self):
        write_file(self.source, "edited.txt", b"base")
        sync.sync_directories(self.source, self.target)
        write_file(self.target, "edited.txt", b"updated")
        write_file(self.source, "nested/first", b"first")
        write_file(self.source, "second", b"second")
        write_file(self.target, "third", b"third")
        write_file(self.source, "conflict.txt", b"mine")
        write_file(self.target, "conflict.txt", b"yours")
        self.assertEqual(self.run_cli("diff", "source", "target", "--two-way", "--summary"),
                         "源 → 目标：新增目录 1，新增文件 2，修改文件 0\n"
                         "目标 → 源：新增目录 0，新增文件 1，修改文件 1\n冲突 1\n")

    def test_diff_summary_config_shows_zeros_and_allows_cli_override(self):
        write_file(self.root, "sync.json", b'{"diff":{"source":"source","target":"target","summary":true}}')
        self.assertEqual(self.run_cli("diff"), "新增目录 0，新增文件 0，修改文件 0，重命名 0，目标多余 0，冲突 0\n")
        write_file(self.source, "visible.txt", b"hello")
        self.assertIn("visible.txt", self.run_cli("diff", "--no-summary"))
        self.assertFalse((self.target / sync.STATE_DIR).exists())

    def test_status_cli_counts_files_renames_and_conflicts_without_writes(self):
        write_file(self.source, "nested/new", b"new file")
        write_file(self.source, "renamed", b"same")
        old = write_file(self.target, "old", b"same")
        write_file(self.target, "extra", b"keep")
        write_file(self.source, "conflict", b"mine")
        write_file(self.target, "conflict", b"yours")
        write_file(self.source, "skip.tmp", b"ignored")
        write_file(self.target / sync.HISTORY_DIR, "data/version", b"ignored")
        output = self.run_cli("status", "source", "target", "--exclude", "*.tmp")
        self.assertEqual(output, "源文件：3  目标文件：3  待同步：2  冲突：1  上次同步：从未同步\n")
        self.assertFalse((self.target / sync.STATE_DIR).exists())
        self.assertFalse((self.target / "nested").exists())
        self.assertEqual(old.read_bytes(), b"same")

    def test_status_two_way_config_includes_reverse_changes_and_keeps_baseline(self):
        for name in ("edit", "conflict"):
            write_file(self.source, name, b"base")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        baseline = state.read_bytes()
        os.utime(state, (946684800, 946684800))
        write_file(self.target, "edit", b"changed")
        write_file(self.target, "right", b"right")
        write_file(self.source, "left", b"left")
        write_file(self.source, "conflict", b"mine")
        write_file(self.target, "conflict", b"yours")
        write_file(self.root, "sync.json", json.dumps({
            "status": {"source": "source", "target": "target", "two_way": True, "checksum": True},
        }).encode())
        self.assertEqual(self.run_cli("status"),
                         "源文件：3  目标文件：3  待同步：3  冲突：1  上次同步：2000-01-01 00:00:00 UTC\n")
        self.assertEqual(state.read_bytes(), baseline)
        self.assertEqual(state.stat().st_mtime, 946684800)

    def test_status_timestamp_updates_on_success_including_empty_and_noop_sync_only(self):
        args = ("source", "target")
        self.run_cli("sync", *args)
        state = sync.state_path(self.source, self.target)
        self.assertRegex(self.run_cli("status", *args), r"待同步：0  冲突：0  上次同步：\d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC")
        os.utime(state, (946684800, 946684800))
        self.run_cli("sync", *args, "--dry-run")
        pending = write_file(self.source, "pending", b"new")
        with patch("sync.write_at", side_effect=OSError("interrupted")), self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target)
        self.assertIn("上次同步：2000-01-01 00:00:00 UTC", self.run_cli("status", *args))
        pending.unlink()
        self.run_cli("sync", *args)
        self.assertGreater(state.stat().st_mtime, 946684800)

    def test_status_damaged_state_warns_without_repair_or_false_timestamp(self):
        state = sync.state_path(self.source, self.target)
        write_file(state.parent, state.name, b"invalid")
        result = subprocess.run([sys.executable, str(SCRIPT), "status", "source", "target"], cwd=self.root,
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("状态损坏", result.stderr)
        self.assertIn("上次同步：未知", result.stdout)
        self.assertEqual(state.read_bytes(), b"invalid")
        self.assertEqual(list(state.parent.iterdir()), [state])

    def test_verify_cli_detects_corruption_with_unchanged_size_and_mtime_without_repair(self):
        name = "docs/备份 📦.bin"
        data = b"a" * (1024 * 1024) + b"end"
        source = write_file(self.source, name, data)
        write_file(self.source, "unchanged", b"ok")
        self.run_cli("sync", "source", "target")
        state = sync.state_path(self.source, self.target)
        baseline = state.read_bytes()
        self.assertIn("校验通过", self.run_cli("verify", "source", "target"))

        damaged = data[:-1] + b"!"
        target = write_file(self.target, name, damaged)
        self.assertEqual(target.stat().st_size, source.stat().st_size)
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "verify", "source", "target"], cwd=self.root,
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(f"内容不一致（SHA-256）：{name}", result.stdout)
        self.assertNotIn("unchanged", result.stdout)
        self.assertNotIn("校验通过", result.stdout)
        self.assertEqual(target.read_bytes(), damaged)
        self.assertEqual(source.read_bytes(), data)
        self.assertEqual(state.read_bytes(), baseline)
        self.assertEqual(list(target.parent.iterdir()), [target])

    def test_verify_rehashes_both_sides_without_state_and_obeys_source_ignore_rules(self):
        rules = write_file(self.source, ".syncignore", b"*.tmp\n")
        empty = write_file(self.source, "empty", b"")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "ignored.tmp", b"left")
        write_file(self.target, "ignored.tmp", b"right")
        write_file(self.target, f"{sync.PARTIAL_DIR}/pending.part", b"pending")
        write_file(self.target, "old.conflict-20260101-000000.txt", b"keep")
        with (
            patch("sync.load_state", side_effect=AssertionError("校验不应读取同步状态")),
            patch("sync.sha256_file", wraps=sync.sha256_file) as digest,
        ):
            result = sync.verify_directories(self.source, self.target)
        self.assertEqual(result.differences, {})
        self.assertEqual(result.checked, 2)
        self.assertCountEqual([call.args[0] for call in digest.call_args_list],
                              [rules, empty, self.target / rules.name, self.target / empty.name])

    def test_verify_lists_all_path_differences_without_inferring_renames(self):
        write_file(self.source, "missing", b"same")
        write_file(self.target, "extra", b"same")
        write_file(self.source, "type", b"file")
        (self.target / "type").mkdir()
        (self.source / "left").mkdir()
        (self.target / "right").mkdir()
        write_file(self.source, "changed", b"one")
        write_file(self.target, "changed", b"two!")
        result = sync.verify_directories(self.source, self.target)
        self.assertEqual(result.differences, {
            "missing": "目标缺失", "extra": "目标多余", "left/": "目标缺失", "right/": "目标多余",
            "type": "类型不一致", "changed": "内容不一致（SHA-256）",
        })
        self.assertFalse((self.target / sync.STATE_DIR).exists())

    @unittest.skipUnless(os.name == "posix", "需要 POSIX 权限位")
    def test_verify_checks_file_permissions_but_ignores_timestamp_only_changes(self):
        write_file(self.source, "script", b"run").chmod(0o755)
        target = write_file(self.target, "script", b"run", LATER_NS)
        target.chmod(0o644)
        result = sync.verify_directories(self.source, self.target)
        self.assertEqual(result.differences, {"script": "权限不一致"})
        target.chmod(0o755)
        self.assertEqual(sync.verify_directories(self.source, self.target).differences, {})

    def test_verify_compares_link_text_without_following_links(self):
        for root in (self.source, self.target):
            self.make_link(root / "same", "dangling")
        self.make_link(self.source / "changed", "left")
        self.make_link(self.target / "changed", "right")
        self.make_link(self.source / "type", "missing")
        write_file(self.target, "type", b"file")
        with patch("sync.sha256_file", side_effect=AssertionError("不应跟随链接")):
            result = sync.verify_directories(self.source, self.target)
        self.assertEqual(result.differences, {"changed": "链接指向不一致", "type": "类型不一致"})

    def test_diff_classifies_added_modified_and_extra_files(self):
        write_file(self.source, "size.txt", b"short")
        write_file(self.source, "time.txt", b"old")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "docs/new.txt", b"new")
        write_file(self.target, "old.txt", b"extra")
        write_file(self.source, "size.txt", b"longer")
        write_file(self.source, "time.txt", b"new", LATER_NS)
        for root in (self.source, self.target):
            write_file(root, "unchanged.txt", b"same")

        diff = sync.compare_directories(self.source, self.target)
        self.assertEqual(diff.added, ["docs/new.txt"])
        self.assertEqual(diff.modified, ["size.txt", "time.txt"])
        self.assertEqual(diff.extra, ["old.txt"])

    def create_conflict(self, name="docs/note.txt"):
        write_file(self.source, name, b"base")
        sync.sync_directories(self.source, self.target)
        source = write_file(self.source, name, b"mine")
        target = write_file(self.target, name, b"your")
        return source, target

    def test_two_way_previews_and_copies_both_trees_without_inferring_renames(self):
        write_file(self.source, "left/a", b"same")
        write_file(self.target, "right/b", b"same")
        (self.source / "empty-left").mkdir()
        (self.target / "empty-right").mkdir()
        for command in (("diff",), ("sync", "--dry-run")):
            output = self.run_cli(*command, "source", "target", "--two-way")
            self.assertIn("源 → 目标", output)
            self.assertIn("目标 → 源", output)
            self.assertIn("right/b", output)
            self.assertFalse((self.source / "right").exists())
            self.assertFalse((self.target / "left").exists())
            self.assertFalse((self.target / sync.STATE_DIR).exists())
        self.run_cli("sync", "source", "target", "--two-way")
        for root in (self.source, self.target):
            self.assertEqual((root / "left/a").read_bytes(), b"same")
            self.assertEqual((root / "right/b").read_bytes(), b"same")
            self.assertTrue((root / "empty-left").is_dir())
            self.assertTrue((root / "empty-right").is_dir())
        self.assertEqual(sync.compare_directories(self.source, self.target, two_way=True), sync.DirectoryDiff([], [], []))

    def test_two_way_routes_edits_by_content_and_records_both_file_identities(self):
        write_file(self.source, "left", b"base")
        write_file(self.target, "right", b"base")
        sync.sync_directories(self.source, self.target, two_way=True)
        write_file(self.source, "left", b"mine")
        write_file(self.target, "right", b"your")
        preview = sync.sync_directories(self.source, self.target, two_way=True, dry_run=True)
        self.assertEqual(preview.modified, ["left"])
        self.assertEqual(preview.reverse_modified, ["right"])
        self.assertEqual((self.source / "right").read_bytes(), b"base")
        result = sync.sync_directories(self.source, self.target, two_way=True, block_size=2)
        self.assertEqual(result.bytes_written, 8)
        self.assertEqual(result.conflicts, [])
        self.assertEqual((self.target / "left").read_bytes(), b"mine")
        self.assertEqual((self.source / "right").read_bytes(), b"your")
        with patch("sync.sha256_file", side_effect=AssertionError("反向同步后不应重新计算摘要")):
            again = sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(again, sync.DirectoryDiff([], [], []))
        self.assertEqual(again.bytes_written, 0)

    def test_two_way_restores_deletions_and_preserves_edits_on_the_surviving_side(self):
        write_file(self.source, "left", b"original")
        write_file(self.source, "right", b"original")
        sync.sync_directories(self.source, self.target, two_way=True)
        (self.source / "left").unlink()
        (self.target / "right").unlink()
        write_file(self.target, "left", b"updated")
        result = sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(result.added, ["right"])
        self.assertEqual(result.reverse_added, [])
        self.assertEqual(result.conflicts, ["left"])
        self.assertEqual(result.conflict_actions, {"left": "target"})
        self.assertEqual(result.extra, [])
        for root in (self.source, self.target):
            self.assertEqual((root / "left").read_bytes(), b"updated")
            self.assertEqual((root / "right").read_bytes(), b"original")

    def test_two_way_delete_modify_keeps_edits_in_both_directions_under_every_policy(self):
        for policy in ("both", "source", "target"):
            with self.subTest(policy=policy):
                for name in ("left", "right"):
                    write_file(self.source, name, b"base")
                    write_file(self.target, name, b"base")
                sync.sync_directories(self.source, self.target, two_way=True)
                (self.target / "left").unlink()
                (self.source / "right").unlink()
                write_file(self.source, "left", b"mine")
                write_file(self.target, "right", b"your")
                result = sync.sync_directories(self.source, self.target, two_way=True, conflict=policy)
                self.assertEqual(result.conflicts, ["left", "right"])
                self.assertEqual(result.conflict_actions, {"left": "source", "right": "target"})
                self.assertEqual(result.conflict_copies, {})
                for root in (self.source, self.target):
                    self.assertEqual((root / "left").read_bytes(), b"mine")
                    self.assertEqual((root / "right").read_bytes(), b"your")
                report = json.loads(result.report_path.read_text(encoding="utf-8"))
                self.assertEqual(report["conflicts"], [
                    {"path": "left", "type": "delete_modify", "deleted_side": "target", "action": "source", "copy": None},
                    {"path": "right", "type": "delete_modify", "deleted_side": "source", "action": "target", "copy": None},
                ])
                again = sync.sync_directories(self.source, self.target, two_way=True, checksum=True)
                self.assertEqual(again, sync.DirectoryDiff([], [], []))

    def test_two_way_delete_modify_preview_reports_without_restoring_or_writing(self):
        original = write_file(self.source, "note", b"before")
        sync.sync_directories(self.source, self.target, two_way=True)
        original.unlink()
        write_file(self.target, "note", b"edited version")
        state = sync.state_path(self.source, self.target)
        saved = state.read_bytes()
        for command in (("diff",), ("sync", "--dry-run")):
            output = self.run_cli(*command, "source", "target", "--two-way")
            self.assertIn("删改冲突", output)
            self.assertIn("保留目标端修改", output)
            self.assertFalse(original.exists())
            self.assertEqual(state.read_bytes(), saved)
            self.assertFalse(state.with_suffix(".conflicts.json").exists())
        output = self.run_cli("sync", "source", "target", "--two-way")
        self.assertIn("已补回源端", output)
        self.assertEqual(original.read_bytes(), b"edited version")

    def test_two_way_delete_modify_failed_copy_does_not_create_an_empty_file(self):
        source = write_file(self.source, "note", b"before")
        sync.sync_directories(self.source, self.target, two_way=True)
        target = self.target / "note"
        target.unlink()
        source.write_bytes(b"preserve this edit")
        with patch("sync.write_at", side_effect=OSError("interrupted")), self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(source.read_bytes(), b"preserve this edit")
        self.assertFalse(target.exists())
        retry = sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(retry.conflicts, ["note"])
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_two_way_rejects_delete_before_modifying_either_side(self):
        target = write_file(self.target, "local", b"keep")
        with self.assertRaisesRegex(ValueError, "--delete"):
            sync.sync_directories(self.source, self.target, two_way=True, delete=True)
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "sync", "source", "target", "--two-way", "--delete"],
            cwd=self.root, capture_output=True, text=True, timeout=10,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--delete", result.stderr)
        self.assertEqual(list(self.source.iterdir()), [])
        self.assertEqual(list(self.target.iterdir()), [target])

    def test_two_way_conflict_policies_converge_and_do_not_repeat(self):
        for policy, expected in (("both", b"mine"), ("source", b"mine"), ("target", b"your")):
            with self.subTest(policy=policy):
                source, target = self.create_conflict(policy)
                result = sync.sync_directories(self.source, self.target, two_way=True, conflict=policy)
                self.assertEqual(result.conflicts, [policy])
                self.assertEqual(source.read_bytes(), expected)
                self.assertEqual(target.read_bytes(), expected)
                if policy == "both":
                    self.assertEqual((self.target / result.conflict_copies[policy]).read_bytes(), b"your")
                else:
                    self.assertFalse(result.conflict_copies)
                again = sync.sync_directories(self.source, self.target, two_way=True, checksum=True)
                self.assertEqual(again, sync.DirectoryDiff([], [], []))

    def test_two_way_respects_target_ignore_rules_and_skips_metadata(self):
        write_file(self.target, ".syncignore", b"*.local\n")
        write_file(self.target, "private.local", b"private")
        write_file(self.source, "other.local", b"other")
        write_file(self.target, "visible", b"ok")
        sync.sync_directories(self.source, self.target, two_way=True)
        self.assertFalse((self.source / "private.local").exists())
        self.assertFalse((self.target / "other.local").exists())
        self.assertEqual((self.source / "visible").read_bytes(), b"ok")
        sync.sync_directories(self.source, self.target, two_way=True)
        self.assertFalse((self.source / sync.STATE_DIR).exists())

    def test_two_way_reverse_transfer_does_not_follow_source_symlinks(self):
        outside = write_file(self.root, "outside", b"keep")
        write_file(self.target, "incoming", b"update")
        try:
            (self.source / "incoming").symlink_to(outside)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        with self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target, two_way=True)
        self.assertEqual(outside.read_bytes(), b"keep")

    def test_two_way_watch_detects_target_only_changes(self):
        def edit_once(interval):
            if (self.target / "incoming").exists():
                raise KeyboardInterrupt
            write_file(self.target, "incoming", b"new")

        with patch("sync.time.sleep", side_effect=edit_once), patch("sys.stdout", new_callable=StringIO):
            sync.watch_directories(self.source, self.target, two_way=True, debounce=0)
        self.assertEqual((self.source / "incoming").read_bytes(), b"new")

    def test_history_cli_restores_by_timestamp_and_limits_each_path_independently(self):
        name = "docs/报告 01.txt"
        other = "archive/报告 01.txt"
        for path in (name, other):
            write_file(self.source, path, b"first")
        args = ("sync", "source", "target", "--keep-versions", "2")
        self.run_cli(*args)
        history = self.target / ".sync-history"
        self.assertFalse(history.exists())
        write_file(self.source, other, b"another")
        for contents in (b"second", b"third", b"fourth"):
            write_file(self.source, name, contents)
            self.run_cli(*args)
        versions = sorted((history / name).iterdir())
        self.assertEqual([entry.read_bytes() for entry in versions], [b"second", b"third"])
        self.assertEqual([entry.read_bytes() for entry in (history / other).iterdir()], [b"first"])
        selected = versions[0].name
        datetime.strptime(selected, "%Y%m%dT%H%M%S.%fZ")
        restored = self.root / "recovered.txt"
        shutil.copy2(history / name / selected, restored)
        self.assertEqual(restored.read_bytes(), b"second")
        self.assertEqual((self.target / name).read_bytes(), b"fourth")
        self.run_cli(*args, "--delete")
        self.assertEqual(sorted((history / name).iterdir()), versions)
        self.assertNotIn(".sync-history", self.run_cli("scan", "target"))
        self.assertIn("校验通过", self.run_cli("verify", "source", "target"))

    def test_history_count_prunes_across_paths_by_saved_time_only_when_enabled(self):
        history = self.target / sync.HISTORY_DIR
        oldest = write_file(history / "z/doc", "20000101T000000.000000Z", b"old", LATER_NS)
        middle = write_file(history / "a/doc", "20000102T000000.000000Z", b"middle")
        newest = write_file(history / "z/doc", "20000103T000000.000000Z", b"new", 0)
        write_file(self.root, "sync.json", b'{"sync":{"keep_versions":5,"history_max_count":2}}')
        args = ("sync", "source", "target")
        for override in (("--dry-run",), ("--keep-versions", "0"), ("--history-max-count", "0")):
            self.run_cli(*args, *override)
            self.assertTrue(oldest.exists())
        self.run_cli(*args)
        self.assertFalse(oldest.exists())
        self.assertEqual(middle.read_bytes(), b"middle")
        self.assertEqual(newest.read_bytes(), b"new")

    def test_history_combined_limits_stop_at_exact_bytes_and_keep_oversized_latest(self):
        write_file(self.source, "data", b"last")
        sync.sync_directories(self.source, self.target)
        history = self.target / sync.HISTORY_DIR
        oldest = write_file(history / "other", "20000101T000000.000000Z", b"1")
        stamp = "20000102T000000.000000Z"
        earlier = write_file(history / "data", stamp, b"22", LATER_NS)
        later = write_file(history / "data", stamp + "-000001", b"333")
        write_file(self.source, "data", b"current")
        args = ("sync", "source", "target", "--keep-versions", "5", "--history-max-count", "3")
        self.run_cli(*args, "--history-max-bytes", "7")
        self.assertFalse(oldest.exists() or earlier.exists())
        self.assertEqual(later.read_bytes(), b"333")
        latest, = set((history / "data").iterdir()) - {later}
        self.assertEqual(latest.read_bytes(), b"last")
        self.run_cli(*args, "--history-max-bytes", "1")
        self.assertEqual(list((history / "data").iterdir()), [latest])
        self.assertEqual(latest.read_bytes(), b"last")
        self.assertEqual((self.target / "data").read_bytes(), b"current")

    def test_history_pruning_ignores_links_and_unrelated_files(self):
        history = self.target / sync.HISTORY_DIR
        stamp = "20000101T000000.000000Z"
        outside = write_file(self.root / "outside", stamp, b"untouched")
        unrelated = write_file(history / "doc", "notes", b"untouched")
        misplaced = write_file(history, stamp, b"untouched")
        self.make_link(history / "other", outside.parent, directory=True)
        self.make_link(history / "doc" / stamp, outside)
        old = write_file(history / "doc", "20000102T000000.000000Z", b"old")
        new = write_file(history / "doc", "20000103T000000.000000Z", b"new")
        sync.sync_directories(self.source, self.target, keep_versions=3, history_max_count=1)
        self.assertFalse(old.exists())
        self.assertEqual(new.read_bytes(), b"new")
        self.assertTrue((history / "doc" / stamp).is_symlink())
        for path in (outside, unrelated, misplaced):
            self.assertEqual(path.read_bytes(), b"untouched")

    def test_history_limits_reject_negative_or_non_integer_values(self):
        for option in ("history-max-count", "history-max-bytes"):
            args = ["sync", self.source, self.target]
            self.assert_cli_error(2, [*args, "--no-config", "--" + option, "-1"], option, "非负整数")
            config = write_file(self.root, "settings.json", json.dumps({option: True}).encode())
            self.assert_cli_error(2, [*args, "--config", config], option.replace("-", "_"), "整数")

    def test_restore_cli_lists_selects_and_recovers_the_pre_restore_version(self):
        name = "docs/报告 01.txt"
        for contents, mtime in ((b"first", MTIME_NS), (b"second", LATER_NS), (b"latest", LATER_NS)):
            write_file(self.source, name, contents, mtime)
            self.run_cli("sync", "source", "target", "--keep-versions", "2")
        current = self.target / name
        history = self.target / sync.HISTORY_DIR / name
        first, second = sorted(history.iterdir())
        state = sync.state_path(self.source, self.target)
        baseline = state.read_bytes()
        command = ("restore", "target", name)
        listing = self.run_cli(*command, "--list")
        self.assertEqual(self.run_cli(*command), listing)
        self.assertIn(f"1  {second.name}  6 字节", listing)
        self.assertIn(f"2  {first.name}  5 字节", listing)
        self.assertEqual(current.read_bytes(), b"latest")
        self.assertEqual(sorted(history.iterdir()), [first, second])

        output = self.run_cli(*command, "--version", "2")
        self.assertIn(first.name, output)
        self.assertEqual(current.read_bytes(), b"first")
        self.assertEqual(current.stat().st_mtime_ns, first.stat().st_mtime_ns)
        saved, = set(history.iterdir()) - {first, second}
        self.assertIn(saved.name, output)
        self.assertEqual(saved.read_bytes(), b"latest")
        self.assertIn(saved.name, self.run_cli(*command))
        self.run_cli(*command, "--version", saved.name)
        self.assertEqual(current.read_bytes(), b"latest")
        self.assertEqual([entry.read_bytes() for entry in sorted(history.iterdir())],
                         [b"first", b"second", b"latest", b"first"])
        self.assertEqual(state.read_bytes(), baseline)
        self.assertIn("校验通过", self.run_cli("verify", "source", "target"))

    def test_restore_missing_file_and_invalid_selections_do_not_create_history(self):
        name = "gone/file"
        self.assertIn("暂无历史版本", self.run_cli("restore", "target", name))
        self.assertFalse(list(self.target.iterdir()))
        version = write_file(self.target / sync.HISTORY_DIR / name, "20261226T120000.000000Z", b"old")
        for selected in ("0", "2", "../other", "20261226T120001.000000Z"):
            with self.subTest(selected=selected):
                self.assert_cli_error(1, ["restore", self.target, name, "--version", selected, "--no-config"],
                                      "找不到历史版本")
        self.assertFalse((self.target / "gone").exists())
        self.run_cli("restore", "target", name, "--version", version.name)
        self.assertEqual((self.target / name).read_bytes(), b"old")
        self.assertEqual(list(version.parent.iterdir()), [version])

    def test_restore_failed_backup_or_replace_leaves_current_and_history_intact(self):
        current = write_file(self.target, "data", b"current")
        version = write_file(self.target / sync.HISTORY_DIR / "data", "20261226T120000.000000Z", b"old")
        for failure in (patch("sync.os.fsync", side_effect=[None, OSError(errno.ENOSPC, "disk full")]),
                        patch("sync._replace_file", side_effect=OSError("replace failed"))):
            with failure, self.assertRaises(OSError):
                sync.restore_file(self.target, "data", version.name)
            self.assertEqual(current.read_bytes(), b"current")
            self.assertEqual(list(version.parent.iterdir()), [version])
            self.assertEqual(version.read_bytes(), b"old")
            self.assertCountEqual(self.target.iterdir(), [current, self.target / sync.HISTORY_DIR])

    def test_restore_rejects_unsafe_paths_and_symlinks(self):
        outside = write_file(self.root, "outside", b"safe")
        for name in ("../outside", str(outside), ".sync-history/data", "nested/.sync-state/data", ".sync-partials/x"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "相对文件路径"):
                sync.restore_file(self.target, name, "1")
        version = write_file(self.target / sync.HISTORY_DIR / "data", "20261226T120000.000000Z", b"old")
        self.make_link(self.target / "data", outside)
        with self.assertRaises(OSError):
            sync.restore_file(self.target, "data", "1")
        (self.target / "data").unlink()
        version.unlink()
        self.make_link(version, outside)
        with self.assertRaisesRegex(ValueError, "找不到历史版本"):
            sync.restore_file(self.target, "data", version.name)
        self.assertEqual(outside.read_bytes(), b"safe")
        self.assertFalse((self.target / "data").exists())

    def test_history_disabled_preview_and_timestamp_changes_create_no_versions(self):
        source = write_file(self.source, "data", b"one")
        self.run_cli("sync", "source", "target")
        write_file(self.source, "data", b"two")
        self.run_cli("sync", "source", "target", "--keep-versions", "2", "--dry-run")
        self.assertEqual((self.target / "data").read_bytes(), b"one")
        self.run_cli("sync", "source", "target")
        os.utime(source, ns=(LATER_NS, LATER_NS))
        self.run_cli("sync", "source", "target", "--keep-versions", "2")
        self.assertFalse((self.target / sync.HISTORY_DIR).exists())
        self.assert_cli_error(2, ["sync", self.source, self.target, "--keep-versions", "-1", "--no-config"],
                              "--keep-versions", "非负整数")

    def test_history_same_timestamp_and_failed_commit_keep_last_good_version(self):
        write_file(self.source, "data", b"original")
        sync.sync_directories(self.source, self.target)
        directory = self.target / sync.HISTORY_DIR / "data"
        fixed = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
        with patch("sync.datetime") as clock:
            clock.now.return_value = fixed
            for contents in (b"next", b"current", b"latest"):
                write_file(self.source, "data", contents)
                sync.sync_directories(self.source, self.target, keep_versions=1)
            saved, = directory.iterdir()
            self.assertEqual(saved.read_bytes(), b"current")
            older = write_file(directory.parent / "other", "20000101T000000.000000Z", b"old")
            write_file(self.source, "data", b"unfinished")
            with patch("sync._replace_file", side_effect=OSError("commit failed")), self.assertRaises(OSError):
                sync.sync_directories(self.source, self.target, keep_versions=1, history_max_count=1)
        self.assertEqual(older.read_bytes(), b"old")
        self.assertEqual((self.target / "data").read_bytes(), b"latest")
        self.assertEqual(list(directory.iterdir()), [saved])
        self.assertEqual(saved.read_bytes(), b"current")

    def test_history_two_way_watch_saves_the_overwritten_side_and_skips_history(self):
        write_file(self.source, "doc", b"old source")
        sync.sync_directories(self.source, self.target)
        write_file(self.target, "doc", b"target edit")
        older = write_file(self.source / sync.HISTORY_DIR / "other", "20000101T000000.000000Z", b"old")
        config = write_file(self.root, "job.json", b'{"watch":{"two_way":true,"keep_versions":1,"history_max_bytes":10}}')
        command = ["sync.py", "watch", str(self.source), str(self.target), "--config", str(config)]
        with (patch.object(sys, "argv", command), patch("sync.time.sleep", side_effect=KeyboardInterrupt),
              patch("sys.stdout", StringIO())):
            sync.main()
        saved, = (self.source / sync.HISTORY_DIR / "doc").iterdir()
        self.assertEqual(saved.read_bytes(), b"old source")
        self.assertFalse(older.exists())
        self.assertEqual((self.source / "doc").read_bytes(), b"target edit")
        sync.sync_directories(self.source, self.target, two_way=True, keep_versions=1)
        self.assertFalse((self.target / sync.HISTORY_DIR).exists())
        self.assertEqual([name for name, _ in sync._plan_push(self.source)[1]], ["doc"])

    def test_history_skips_unsafe_directory_without_overwriting_target(self):
        source, target = self.create_conflict("docs/data")
        outside = self.root / "outside"
        outside.mkdir()
        history = self.target / sync.HISTORY_DIR
        history.mkdir()
        self.make_link(history / "docs", outside, directory=True)
        with self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target, keep_versions=1)
        self.assertEqual(list(outside.iterdir()), [])
        self.assertEqual(target.read_bytes(), b"your")
        self.assertEqual(source.read_bytes(), b"mine")
        self.assertFalse(list(target.parent.glob("*.conflict-*")))

    def test_history_server_keeps_old_small_and_resumable_files_but_not_identical_pushes(self):
        names = ("files/small", "files/large")
        for name, size in zip(names, (4, sync.DEFAULT_BLOCK_SIZE + 1)):
            write_file(self.source, name, b"A" * size)
            write_file(self.target, name, b"old")
        older = write_file(self.target / sync.HISTORY_DIR / "other", "20000101T000000.000000Z", b"old")
        with self.push_server(2, keep_versions=1, history_max_count=2):
            sync.push_directory(self.source, "localhost", 8765, workers=2)
            sync.push_directory(self.source, "localhost", 8765, workers=2)
        self.assertFalse(older.exists())
        for name in names:
            saved, = (self.target / sync.HISTORY_DIR / name).iterdir()
            self.assertEqual(saved.read_bytes(), b"old")
            self.assertEqual((self.target / name).read_bytes(), (self.source / name).read_bytes())

    def test_history_write_failure_preserves_target_and_does_not_publish_partial_version(self):
        source, target = self.create_conflict("docs/data")
        with patch("sync.os.fsync", side_effect=[None, OSError(errno.ENOSPC, "disk full")]):
            with self.assertRaisesRegex(OSError, "磁盘空间不足"):
                sync.sync_directories(self.source, self.target, keep_versions=1)
        history = self.target / sync.HISTORY_DIR / "docs/data"
        self.assertEqual(list(history.iterdir()), [])
        self.assertEqual(target.read_bytes(), b"your")
        sync.sync_directories(self.source, self.target, keep_versions=1)
        saved, = history.iterdir()
        self.assertEqual(saved.read_bytes(), b"your")
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_default_keeps_both_reports_copy_and_protects_it_from_delete(self):
        source, target = self.create_conflict()
        report = sync.state_path(self.source, self.target).with_suffix(".conflicts.json")
        preview = self.run_cli("sync", "source", "target", "--dry-run", "--delete")
        self.assertIn("保留两份", preview)
        self.assertIn("冲突副本", preview)
        self.assertFalse(report.exists())
        self.assertEqual(list(target.parent.iterdir()), [target])
        self.assertEqual(target.read_bytes(), b"your")

        output = self.run_cli("sync", "source", "target", "--delete")
        self.assertIn("冲突报告（1）", output)
        self.assertIn(str(report), output)
        saved = json.loads(report.read_text(encoding="utf-8"))
        self.assertEqual(saved["policy"], "both")
        entry, = saved["conflicts"]
        self.assertEqual((entry["path"], entry["action"]), ("docs/note.txt", "both"))
        self.assertRegex(entry["copy"], r"^docs/note\.conflict-\d{8}-\d{6}\.txt$")
        self.assertIn(entry["copy"], output)
        backup = self.target / entry["copy"]
        self.assertEqual(backup.read_bytes(), b"your")
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertEqual(sync.sync_directories(self.source, self.target, delete=True), sync.DirectoryDiff([], [], []))
        self.assertEqual(backup.read_bytes(), b"your")

    def test_keep_source_replaces_target_without_a_conflict_copy(self):
        source, target = self.create_conflict()
        output = self.run_cli("sync", "source", "target", "--conflict", "source")
        self.assertIn("保留源", output)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertEqual(list(target.parent.iterdir()), [target])
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_keep_both_does_not_overwrite_an_existing_timestamped_copy(self):
        source, target = self.create_conflict("data")
        now = sync.datetime.now(sync.timezone.utc)
        with patch("sync.datetime") as clock:
            clock.now.return_value = now
            existing = write_file(self.target, f"data.conflict-{now:%Y%m%d-%H%M%S}", b"earlier")
            result = sync.sync_directories(self.source, self.target, delete=True, conflict="both")
        self.assertEqual(existing.read_bytes(), b"earlier")
        self.assertEqual(result.conflict_copies["data"], existing.name + "-1")
        self.assertEqual((self.target / result.conflict_copies["data"]).read_bytes(), b"your")
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_keep_both_restores_target_if_commit_fails(self):
        source, target = self.create_conflict()
        partial, progress = sync.partial_paths(target)
        replace = Path.replace

        def fail_commit(path, destination):
            if path == partial:
                raise OSError("commit failed")
            return replace(path, destination)

        with patch.object(Path, "replace", fail_commit), self.assertRaisesRegex(OSError, "commit failed"):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(target.read_bytes(), b"your")
        self.assertEqual(source.read_bytes(), b"mine")
        self.assertEqual(list(target.parent.glob("*.conflict-*")), [])
        self.assertTrue(progress.exists())
        self.assertEqual(sync.compare_directories(self.source, self.target).conflicts, ["docs/note.txt"])

    def test_keep_target_skips_conflicts_without_advancing_their_baseline(self):
        name = "docs/笔记.txt"
        write_file(self.source, name, b"base")
        write_file(self.source, "other", b"v1")
        self.run_cli("sync", "source", "target")
        source = write_file(self.source, name, b"mine")
        target = write_file(self.target, name, b"your")
        write_file(self.source, "other", b"v2")

        for command in (("diff",), ("sync", "--dry-run", "--delete")):
            output = self.run_cli(*command, "source", "target")
            self.assertIn("冲突", output)
            self.assertEqual(output.count(name), 1)
        result = sync.sync_directories(self.source, self.target, delete=True, conflict="target")
        self.assertEqual(result.conflicts, [name])
        self.assertEqual(result.conflict_actions, {name: "target"})
        self.assertEqual(result.conflict_copies, {})
        self.assertEqual(result.modified, ["other"])
        self.assertEqual((self.target / "other").read_bytes(), b"v2")
        self.assertEqual(source.read_bytes(), b"mine")
        self.assertEqual(target.read_bytes(), b"your")
        again = sync.sync_directories(self.source, self.target, checksum=True, conflict="target")
        self.assertEqual(again, sync.DirectoryDiff([], [], [], conflicts=[name]))
        self.assertEqual(again.bytes_written, 0)
        self.assertEqual(target.read_bytes(), b"your")

    def test_single_side_edits_are_not_conflicts_and_refresh_the_baseline(self):
        write_file(self.source, "data", b"base")
        sync.sync_directories(self.source, self.target)
        for root, contents in ((self.source, b"first"), (self.source, b"next"), (self.target, b"local")):
            with self.subTest(root=root, contents=contents):
                write_file(root, "data", contents, LATER_NS)
                result = sync.sync_directories(self.source, self.target)
                self.assertEqual(result.modified, ["data"])
                self.assertEqual(result.conflicts, [])
                self.assertEqual((self.target / "data").read_bytes(), (self.source / "data").read_bytes())

    def test_unchanged_files_seed_and_reuse_the_baseline_without_writes(self):
        for root in (self.source, self.target):
            write_file(root, "data", b"same")
        state = sync.state_path(self.source, self.target)
        self.run_cli("diff", "source", "target")
        sync.sync_directories(self.source, self.target, dry_run=True)
        self.assertFalse(state.parent.exists())
        sync.sync_directories(self.source, self.target)
        saved = json.loads(state.read_text(encoding="utf-8"))
        self.assertEqual(saved["version"], 2)
        self.assertEqual(saved["files"]["data"]["sha256"], hashlib.sha256(b"same").hexdigest())
        with (
            patch("sync.sha256_file", side_effect=AssertionError("不应重读未改文件")),
            patch("sync.file_identity", side_effect=AssertionError("应复用扫描时取得的文件标识")),
            patch("sync.partial_paths", side_effect=AssertionError("无续传目录时不应逐文件检查断点")),
            patch("sync.save_state", side_effect=AssertionError("不应重写相同状态")),
        ):
            result = sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(result, sync.DirectoryDiff([], [], []))
        self.assertEqual(result.bytes_written, 0)
        self.assertEqual([entry.path for entry in sync.scan_directory(self.target)], ["data"])
        self.assertTrue(state.is_file())

    def test_fast_compare_hashes_only_the_changed_side_but_checksum_reads_every_file(self):
        names = ("unchanged", "docs/changed")
        for name in names:
            write_file(self.source, name, b"base")
        sync.sync_directories(self.source, self.target)
        changed = write_file(self.target, names[1], b"edit", LATER_NS)
        with patch("sync.sha256_file", wraps=sync.sha256_file) as digest:
            diff = sync.compare_directories(self.source, self.target, two_way=True)
            digest.assert_called_once_with(changed)
            self.assertEqual(diff.reverse_modified, [names[1]])
            digest.reset_mock()
            checked = sync.compare_directories(self.source, self.target, two_way=True, checksum=True)
            self.assertEqual(checked, diff)
            self.assertCountEqual(
                [call.args[0] for call in digest.call_args_list],
                [root / name for root in (self.source, self.target) for name in names],
            )

    def test_fast_compare_rechecks_replacement_with_same_size_and_mtime(self):
        original = write_file(self.source, "data", b"base")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "replacement", b"edit").replace(original)
        with patch("sync.sha256_file", wraps=sync.sha256_file) as digest:
            diff = sync.compare_directories(self.source, self.target)
        self.assertEqual(diff.modified, ["data"])
        digest.assert_called_once_with(original)

    def test_fast_compare_still_resumes_unchanged_files_in_staging_directories(self):
        for name in ("root", "docs/file", "other/file"):
            write_file(self.source, name, b"same")
        sync.sync_directories(self.source, self.target)
        pending = [self.target / "root", self.target / "docs/file"]
        for destination in pending:
            partial, progress = sync.partial_paths(destination)
            partial.parent.mkdir()
            progress.write_bytes(b"")
        with patch("sync.partial_paths", wraps=sync.partial_paths) as paths:
            diff = sync.compare_directories(self.source, self.target)
            self.assertCountEqual([call.args[0] for call in paths.call_args_list], pending)
        self.assertEqual(diff.modified, ["docs/file", "root"])
        sync.sync_directories(self.source, self.target)
        for destination in pending:
            self.assertFalse(sync.partial_paths(destination)[1].exists())

    def test_identical_edits_converge_and_become_the_next_baseline(self):
        write_file(self.source, "data", b"base")
        sync.sync_directories(self.source, self.target)
        for root in (self.source, self.target):
            write_file(root, "data", b"same")
        self.assertEqual(sync.sync_directories(self.source, self.target), sync.DirectoryDiff([], [], []))
        write_file(self.source, "data", b"next")
        self.assertEqual(sync.sync_directories(self.source, self.target).modified, ["data"])
        self.assertEqual((self.target / "data").read_bytes(), b"next")

    def test_preview_and_failed_transfer_do_not_advance_the_baseline(self):
        write_file(self.source, "data", b"before")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        saved = state.read_bytes()
        write_file(self.source, "data", b"source change")
        self.run_cli("sync", "source", "target", "--dry-run")
        with patch("sync.write_at", side_effect=OSError("interrupted")), self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(state.read_bytes(), saved)
        target = write_file(self.target, "data", b"target change")
        output = self.run_cli("sync", "source", "target", "--conflict", "target")
        self.assertIn("冲突", output)
        self.assertEqual(target.read_bytes(), b"target change")
        self.assertEqual(state.read_bytes(), saved)

    def test_delete_vs_edit_cannot_be_deleted_or_reused_as_a_rename(self):
        for name in ("left", "right"):
            write_file(self.source, name, b"base")
        sync.sync_directories(self.source, self.target)
        (self.source / "left").unlink()
        (self.target / "right").unlink()
        left = write_file(self.target, "left", b"edited")
        write_file(self.source, "right", b"edited")
        result = sync.sync_directories(self.source, self.target, delete=True, conflict="target")
        self.assertEqual(result, sync.DirectoryDiff([], [], [], conflicts=["left", "right"]))
        self.assertEqual(left.read_bytes(), b"edited")
        self.assertFalse((self.target / "right").exists())

    def test_ignored_paths_retain_their_last_common_version(self):
        write_file(self.source, "docs/data", b"base")
        sync.sync_directories(self.source, self.target)
        config = write_file(self.source, ".syncignore", b"docs/\n")
        write_file(self.source, "docs/data", b"left")
        target = write_file(self.target, "docs/data", b"right")
        self.assertFalse(sync.sync_directories(self.source, self.target, delete=True).conflicts)
        config.unlink()
        result = sync.sync_directories(self.source, self.target, delete=True, conflict="target")
        self.assertEqual(result.conflicts, ["docs/data"])
        self.assertEqual(target.read_bytes(), b"right")

    def test_deleted_state_treats_different_contents_as_first_sync_conflicts(self):
        write_file(self.source, "same", b"unchanged")
        source, target = self.create_conflict("data")
        state = sync.state_path(self.source, self.target)
        state.unlink()
        preview = sync.sync_directories(self.source, self.target, dry_run=True)
        self.assertEqual(preview.conflicts, ["data"])
        self.assertFalse(state.exists())
        self.assertEqual(target.read_bytes(), b"your")
        result = sync.sync_directories(self.source, self.target)
        self.assertEqual(result.conflicts, ["data"])
        self.assertEqual((self.target / result.conflict_copies["data"]).read_bytes(), b"your")
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertEqual(set(sync.load_state(state)), {"data", "same"})
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_damaged_state_is_backed_up_and_rebuilt_only_on_real_sync(self):
        source, target = self.create_conflict("data")
        target.write_bytes(b"local changes")
        state = sync.state_path(self.source, self.target)
        damaged = b'{"version": 2, "files":'
        state.write_bytes(damaged)
        preview = sync.sync_directories(self.source, self.target, dry_run=True)
        self.assertIn("状态损坏", preview.state_warning)
        self.assertEqual(preview.conflicts, ["data"])
        self.assertEqual(state.read_bytes(), damaged)
        self.assertEqual(list(state.parent.iterdir()), [state])
        result = sync.sync_directories(self.source, self.target)
        backup, = state.parent.glob("*.corrupt-*")
        self.assertEqual(backup.read_bytes(), damaged)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertEqual((self.target / result.conflict_copies["data"]).read_bytes(), b"local changes")
        self.assertEqual(sync.load_state(state)["data"]["sha256"], sync.sha256_file(source).hex())

    def test_delete_with_missing_state_archives_an_unmatched_target_instead_of_losing_it(self):
        source, target = self.create_conflict("data")
        source.unlink()
        sync.state_path(self.source, self.target).unlink()
        preview = sync.sync_directories(self.source, self.target, delete=True, dry_run=True)
        self.assertEqual(preview.conflict_actions, {"data": "archive"})
        self.assertEqual(target.read_bytes(), b"your")
        result = sync.sync_directories(self.source, self.target, delete=True)
        self.assertFalse(target.exists())
        self.assertEqual((self.target / result.conflict_copies["data"]).read_bytes(), b"your")

    def test_valid_json_with_wrong_state_checksum_is_not_trusted(self):
        source, target = self.create_conflict("data")
        state = sync.state_path(self.source, self.target)
        saved = json.loads(state.read_text(encoding="utf-8"))
        saved["files"]["data"]["sha256"] = sync.sha256_file(source).hex()
        state.write_text(json.dumps(saved), encoding="utf-8")
        result = sync.sync_directories(self.source, self.target, conflict="target")
        self.assertIn("状态损坏", result.state_warning)
        self.assertEqual(result.conflicts, ["data"])
        self.assertEqual(target.read_bytes(), b"your")
        self.assertEqual(sync.compare_directories(self.source, self.target).conflicts, ["data"])

    def test_state_serializes_files_once_and_accepts_older_version_two_layout(self):
        write_file(self.source, "笔记/{data}", b"same")
        state = sync.state_path(self.source, self.target)
        with patch("sync._encode_files", wraps=sync._encode_files) as encode:
            sync.sync_directories(self.source, self.target)
            files = sync.load_state(state)
            encode.assert_called_once_with(files)
        saved = json.loads(state.read_bytes())
        self.assertEqual(saved["checksum"], sync.state_checksum(files))
        state.write_text(json.dumps(saved, sort_keys=True), encoding="utf-8")
        self.assertEqual(sync.load_state(state), files)

    def test_compact_state_rejects_changed_content_with_intact_header(self):
        write_file(self.source, "data", b"same")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        state.write_bytes(state.read_bytes().replace(b'"data":', b'"edit":'))
        with self.assertRaises(ValueError):
            sync.load_state(state)

    def test_version_one_state_still_identifies_one_sided_changes(self):
        write_file(self.source, "data", b"base")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        files = sync.load_state(state)
        state.write_text(json.dumps({"version": 1, "files": files}), encoding="utf-8")
        write_file(self.source, "data", b"next")
        result = sync.sync_directories(self.source, self.target)
        self.assertEqual(result.modified, ["data"])
        self.assertEqual(result.conflicts, [])
        self.assertEqual(json.loads(state.read_text(encoding="utf-8"))["version"], 2)

    def test_sync_process_lock_skips_second_instance_and_releases_after_kill(self):
        write_file(self.source, "data", b"pending")
        child = """
import sys
import sync

compare = sync.compare_directories

def wait_before_scan(*args, **kwargs):
    print("ready", flush=True)
    sys.stdin.readline()
    return compare(*args, **kwargs)

sync.compare_directories = wait_before_scan
sync.main()
"""
        with subprocess.Popen(
            [sys.executable, "-B", "-c", child, "sync", self.source, self.target, "--no-config"],
            cwd=SCRIPT.parent, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as first:
            try:
                self.assertEqual(first.stdout.readline(), "ready\n")
                second = subprocess.run(
                    [sys.executable, str(SCRIPT), "sync", "source", "target", "--no-config"],
                    cwd=self.root, capture_output=True, text=True, timeout=5,
                )
                self.assertEqual(second.returncode, 1, second.stderr)
                self.assertIn("正在运行", second.stderr)
                self.assertIn("已跳过", second.stderr)
                self.assertNotIn("Traceback", second.stderr)
                self.assertIsNone(first.poll())
                self.assertFalse((self.target / "data").exists())
                self.assertFalse(sync.state_path(self.source, self.target).exists())
            finally:
                first.kill()
                first.wait(timeout=5)
        self.assertTrue((self.target / sync.STATE_DIR / "sync.lock").is_file())
        self.assertIn("同步完成", self.run_cli("sync", "source", "target"))
        self.assertEqual((self.target / "data").read_bytes(), b"pending")

    def test_sync_process_lock_skips_preview_and_rejects_linked_lock_file(self):
        write_file(self.source, "data", b"pending")
        directory = self.target / sync.STATE_DIR
        self.run_cli("sync", "source", "target", "--dry-run")
        self.assertFalse(directory.exists())
        directory.mkdir()
        outside = write_file(self.root, "outside", b"keep")
        self.make_link(directory / "sync.lock", outside)
        self.assert_cli_error(1, ["sync", self.source, self.target, "--no-config"], "不安全的同步锁文件")
        self.assertEqual(outside.read_bytes(), b"keep")
        self.assertFalse((self.target / "data").exists())

    def test_concurrent_sync_serializes_updates_to_same_state(self):
        files = {f"file-{index}" for index in range(8)}
        for name in files:
            write_file(self.source, name, name.encode())
        ready = Barrier(3, timeout=5)

        def run_sync():
            ready.wait()
            return sync.sync_directories(self.source, self.target).added

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = [pool.submit(run_sync) for _ in range(3)]
            self.assertEqual(sorted(len(result.result()) for result in results), [0, 0, len(files)])
        state = sync.load_state(sync.state_path(self.source, self.target))
        self.assertEqual(set(state), files)
        for name in files:
            self.assertEqual(state[name]["sha256"], hashlib.sha256(name.encode()).hexdigest())

    def test_state_is_separate_for_two_sources_using_one_target(self):
        write_file(self.source, "data", b"base")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "data", b"first edit")
        target = write_file(self.target, "data", b"other edit")
        other = self.root / "other"
        write_file(other, "data", target.read_bytes())
        sync.sync_directories(other, self.target, delete=True)
        self.assertEqual(sync.compare_directories(other, self.target).conflicts, [])
        self.assertEqual(sync.compare_directories(self.source, self.target).conflicts, ["data"])

    def test_state_directory_symlink_is_rejected_before_sync(self):
        write_file(self.source, "data", b"new")
        outside = self.root / "outside"
        outside.mkdir()
        try:
            (self.target / sync.STATE_DIR).symlink_to(outside, target_is_directory=True)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        with self.assertRaisesRegex(OSError, "状态目录"):
            sync.sync_directories(self.source, self.target)
        self.assert_cli_error(1, ["sync", self.source, self.target, "--no-config"], "状态目录")
        self.assertEqual(list(outside.iterdir()), [])
        self.assertFalse((self.target / "data").exists())

    def test_target_edit_during_transfer_survives_and_conflicts_on_retry(self):
        write_file(self.source, "data", b"base")
        sync.sync_directories(self.source, self.target)
        write_file(self.source, "data", b"new source")
        target = self.target / "data"
        write_at = sync.write_at

        def edit_target(*args):
            target.write_bytes(b"local edit")
            return write_at(*args)

        with patch("sync.write_at", side_effect=edit_target), self.assertRaisesRegex(OSError, "目标文件已变化"):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(sync.sync_directories(self.source, self.target, conflict="target").conflicts, ["data"])
        self.assertEqual(target.read_bytes(), b"local edit")

    def test_rename_moves_target_across_directories_without_transfer(self):
        original = write_file(self.source, "old.txt", b"unchanged")
        sync.sync_directories(self.source, self.target)
        old = self.target / "old.txt"
        inode = old.stat().st_ino
        new_name = "docs/归档/new.txt"
        source = self.source / new_name
        source.parent.mkdir(parents=True)
        original.rename(source)
        os.utime(source, ns=(LATER_NS, LATER_NS))

        with patch("sync.transfer_file") as transfer:
            result = sync.sync_directories(self.source, self.target, delete=True)
        transfer.assert_not_called()
        self.assertEqual(result.renamed, [("old.txt", new_name)])
        self.assertEqual((result.added, result.modified, result.extra), ([], [], []))
        self.assertEqual((result.bytes_written, result.bytes_reused), (0, source.stat().st_size))
        new = self.target / new_name
        self.assertFalse(old.exists())
        self.assertEqual(new.stat().st_ino, inode)
        self.assertEqual(new.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertEqual(new.read_bytes(), source.read_bytes())
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_rename_without_delete_reuses_target_and_preserves_independent_old_file(self):
        source = write_file(self.source, "new", b"same bytes", LATER_NS)
        old = write_file(self.target, "old", b"same bytes")
        original_mtime = old.stat().st_mtime_ns
        result = sync.sync_directories(self.source, self.target, block_size=4)
        self.assertEqual(result.renamed, [("old", "new")])
        self.assertEqual((result.bytes_written, result.bytes_reused), (0, 10))
        new = self.target / "new"
        self.assertEqual(new.read_bytes(), source.read_bytes())
        self.assertEqual(new.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertEqual(old.stat().st_mtime_ns, original_mtime)
        self.assertFalse(old.samefile(new))
        self.assertEqual(sync.compare_directories(self.source, self.target).extra, ["old"])

    def test_rename_hashes_only_matching_sizes_and_rejects_different_contents(self):
        new = write_file(self.source, "new", b"new!")
        old = write_file(self.target, "old", b"old!")
        write_file(self.source, "longer", b"longer")
        write_file(self.target, "short", b"x")
        with patch("sync.sha256_file", wraps=sync.sha256_file) as digest:
            diff = sync.compare_directories(self.source, self.target)
        self.assertCountEqual([call.args[0] for call in digest.call_args_list], [new, old])
        self.assertEqual(diff, sync.DirectoryDiff(["longer", "new"], [], ["old", "short"]))

    def test_rename_reuses_unchanged_baseline_and_hashes_each_candidate_at_most_once(self):
        original = write_file(self.source, "old", b"same")
        sync.sync_directories(self.source, self.target)
        new = original.rename(self.source / "new")
        old = self.target / "old"
        for checksum, expected in ((False, [new]), (True, [old, new])):
            with self.subTest(checksum=checksum), patch("sync.sha256_file", wraps=sync.sha256_file) as digest:
                diff = sync.compare_directories(self.source, self.target, checksum=checksum)
                self.assertEqual(diff.renamed, [("old", "new")])
                self.assertCountEqual([call.args[0] for call in digest.call_args_list], expected)
        os.utime(old, ns=(LATER_NS, LATER_NS))
        with patch("sync.sha256_file", wraps=sync.sha256_file) as digest:
            diff = sync.compare_directories(self.source, self.target)
        self.assertEqual(diff.renamed, [("old", "new")])
        self.assertCountEqual([call.args[0] for call in digest.call_args_list], [old, new])

    def test_rename_does_not_guess_between_duplicate_hashes(self):
        for name in ("new1", "new2"):
            write_file(self.source, name, b"copy")
        write_file(self.target, "old", b"copy")
        write_file(self.source, "new", b"data")
        for name in ("old1", "old2"):
            write_file(self.target, name, b"data")
        write_file(self.source, "new-empty", b"")
        write_file(self.target, "old-empty", b"")
        diff = sync.compare_directories(self.source, self.target, checksum=True)
        self.assertEqual(diff.renamed, [("old-empty", "new-empty")])
        self.assertEqual(diff.added, ["new", "new1", "new2"])
        self.assertEqual(diff.extra, ["old", "old1", "old2"])

    def test_rename_cli_previews_are_read_only_and_delete_removes_only_remaining_extras(self):
        write_file(self.source, "nested/new", b"matched")
        old = write_file(self.target, "old", b"matched")
        extra = write_file(self.target, "extra", b"extra")
        for command in (("diff",), ("sync", "--dry-run"), ("sync", "--dry-run", "--delete")):
            with self.subTest(command=command):
                output = self.run_cli(*command, "source", "target", "--checksum")
                self.assertIn("重命名", output)
                self.assertIn("old → nested/new", output)
                self.assertIn("新增（0）", output)
                self.assertEqual(output.count("old"), 1)
                self.assertCountEqual(self.target.iterdir(), [old, extra])
        output = self.run_cli("sync", "source", "target", "--delete", "--checksum")
        self.assertIn("已重命名（1）", output)
        self.assertIn("实际写入：0 字节", output)
        self.assertFalse(old.exists())
        self.assertFalse(extra.exists())
        self.assertEqual((self.target / "nested/new").read_bytes(), b"matched")

    def test_rename_cross_device_uses_verified_local_copy(self):
        source = write_file(self.source, "new", b"abcdef", LATER_NS)
        old = write_file(self.target, "old", b"abcdef")
        with patch.object(Path, "rename", side_effect=OSError(errno.EXDEV, "cross-device")):
            result = sync.sync_directories(self.source, self.target, delete=True, block_size=4)
        self.assertEqual((result.bytes_written, result.bytes_reused), (0, 6))
        self.assertFalse(old.exists())
        self.assertEqual((self.target / "new").read_bytes(), source.read_bytes())
        self.assertEqual((self.target / "new").stat().st_mtime_ns, source.stat().st_mtime_ns)

    def test_rename_does_not_change_metadata_of_other_hard_links(self):
        source = write_file(self.source, "new", b"same", LATER_NS)
        old = write_file(self.target, "old", b"same")
        other = self.root / "other"
        try:
            os.link(old, other)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建硬链接：{error}")
        original_mtime = other.stat().st_mtime_ns
        sync.sync_directories(self.source, self.target, delete=True)
        self.assertFalse(old.exists())
        self.assertEqual(other.stat().st_mtime_ns, original_mtime)
        self.assertEqual((self.target / "new").stat().st_mtime_ns, source.stat().st_mtime_ns)

    def test_rename_finishes_interrupted_local_copy_before_removing_old_name(self):
        write_file(self.source, "new", b"abcdefgh")
        old = write_file(self.target, "old", b"abcdefgh")
        extra = write_file(self.target, "extra", b"keep")
        with (
            patch.object(Path, "rename", side_effect=OSError(errno.EXDEV, "cross-device")),
            patch.object(Path, "replace", side_effect=OSError("interrupted")),
        ):
            with self.assertRaisesRegex(OSError, "interrupted"):
                sync.sync_directories(self.source, self.target, delete=True, block_size=4)
        self.assertEqual(old.read_bytes(), b"abcdefgh")
        self.assertTrue(extra.exists())
        self.assertFalse((self.target / "new").exists())
        result = sync.sync_directories(self.source, self.target, delete=True, block_size=4)
        self.assertEqual(result.bytes_resumed, 8)
        backup = self.target / result.conflict_copies["extra"]
        self.assertEqual(backup.read_bytes(), b"keep")
        self.assertCountEqual(self.target.iterdir(), [self.target / "new", backup, self.target / sync.STATE_DIR])
        self.assertEqual((self.target / "new").read_bytes(), b"abcdefgh")

    def test_rename_restores_old_name_and_skips_delete_on_metadata_failure(self):
        write_file(self.source, "new", b"same", LATER_NS)
        old = write_file(self.target, "old", b"same")
        extra = write_file(self.target, "extra", b"keep")
        with patch("sync.shutil.copystat", side_effect=OSError("metadata failed")):
            with self.assertRaisesRegex(OSError, "metadata failed"):
                sync.sync_directories(self.source, self.target, delete=True)
        self.assertCountEqual(self.target.iterdir(), [old, extra])
        self.assertEqual(old.read_bytes(), b"same")

    def test_rename_rejects_stale_matches_and_new_destination_conflicts(self):
        for change in ("source", "old", "destination"):
            with self.subTest(change=change):
                write_file(self.source, "new", b"same")
                old = write_file(self.target, "old", b"same")
                extra = write_file(self.target, "extra", b"keep")
                new = self.target / "new"
                diff = sync.compare_directories(self.source, self.target)
                changed = {"source": self.source / "new", "old": old, "destination": new}[change]
                changed.write_bytes(b"edit")
                with patch("sync.compare_directories", return_value=diff), self.assertRaises(OSError):
                    sync.sync_directories(self.source, self.target, delete=True)
                self.assertEqual(changed.read_bytes(), b"edit")
                self.assertTrue(old.exists())
                self.assertTrue(extra.exists())
                self.assertEqual(new.exists(), change == "destination")

    def test_rename_rejects_target_symlink(self):
        write_file(self.source, "new", b"same")
        old = write_file(self.target, "old", b"same")
        outside = write_file(self.root, "outside", b"keep")
        try:
            (self.target / "new").symlink_to(outside)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        with self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(outside.read_bytes(), b"keep")
        self.assertEqual(old.read_bytes(), b"same")

    def test_first_sync_finds_conflicts_hidden_by_identical_metadata_even_without_checksum(self):
        write_file(self.source, "data", b"WXYZ")
        target = write_file(self.target, "data", b"ABCD")

        for checksum in (False, True):
            checked = sync.compare_directories(self.source, self.target, checksum=checksum)
            self.assertEqual(checked.modified, [])
            self.assertEqual(checked.conflicts, ["data"])
        self.run_cli("sync", "source", "target", "--checksum")
        self.assertEqual(target.read_bytes(), b"WXYZ")

    def test_checksum_ignores_timestamp_only_changes(self):
        write_file(self.source, "data", b"unchanged", LATER_NS)
        write_file(self.target, "data", b"unchanged")
        diff = sync.compare_directories(self.source, self.target, checksum=True)
        self.assertEqual(diff.modified, [])

    def test_sha256_reads_the_entire_file(self):
        contents = b"a" * (2 * 1024 * 1024) + b"z"
        path = write_file(self.source, "large.bin", contents)
        self.assertEqual(sync.sha256_file(path), hashlib.sha256(contents).digest())

    def test_block_hashes_include_the_short_final_block(self):
        path = write_file(self.source, "data", b"abcdefghij")
        chunks = [b"abcd", b"efgh", b"ij"]
        self.assertEqual(list(sync.iter_blocks(path, 4)), chunks)
        self.assertEqual(list(sync.iter_block_hashes(path, 4)), [
            sync.BlockInfo(index, index * 4, len(chunk), hashlib.sha256(chunk).digest())
            for index, chunk in enumerate(chunks)
        ])

    def test_block_diff_marks_only_the_edited_middle_block(self):
        block_size = 64 * 1024
        original = b"a" * (5 * block_size)
        middle = len(original) // 2
        edited = original[:middle] + b"EDIT" + original[middle + 4:]
        source = write_file(self.source, "data.bin", edited)
        target = write_file(self.target, "data.bin", original)

        diff = sync.compare_blocks(source, target)
        self.assertEqual([block.index for block in diff.changed], [2])
        self.assertEqual(diff.changed[0].offset, 2 * block_size)
        self.assertEqual(diff.changed[0].size, block_size)
        self.assertIsNone(diff.truncate_to)
        output = self.run_cli("block-diff", "source/data.bin", "target/data.bin")
        self.assertIn("待传块（1），共 65536 字节", output)
        self.assertIn("#2  偏移 131072  长度 65536", output)
        self.assertEqual(source.read_bytes(), edited)
        self.assertEqual(target.read_bytes(), original)

    def test_block_diff_marks_both_blocks_when_edit_crosses_boundary(self):
        source = write_file(self.source, "data", b"abcXYfghijkl")
        target = write_file(self.target, "data", b"abcdefghijkl")
        diff = sync.compare_blocks(source, target, block_size=4)
        self.assertEqual([block.index for block in diff.changed], [0, 1])

    def test_block_diff_distinguishes_new_blocks_from_truncation(self):
        short = write_file(self.source, "data", b"abcd")
        long = write_file(self.target, "data", b"abcdefghij")
        growth = sync.compare_blocks(long, short, block_size=4)
        self.assertEqual([(block.offset, block.size) for block in growth.changed], [(4, 4), (8, 2)])
        self.assertIsNone(growth.truncate_to)
        self.assertEqual(sync.compare_blocks(short, long, 4), sync.BlockDiff([], truncate_to=4))

    def test_block_diff_handles_identical_and_empty_files(self):
        source = write_file(self.source, "data", b"")
        target = write_file(self.target, "data", b"")
        self.assertEqual(list(sync.iter_blocks(source)), [])
        self.assertEqual(sync.compare_blocks(source, target), sync.BlockDiff([]))
        target.write_bytes(b"same")
        self.assertEqual(sync.compare_blocks(source, target), sync.BlockDiff([], truncate_to=0))
        source.write_bytes(b"same")
        self.assertEqual(sync.compare_blocks(source, target), sync.BlockDiff([]))

    def test_block_diff_rejects_nonpositive_block_sizes(self):
        source = write_file(self.source, "data", b"source")
        target = write_file(self.target, "data", b"target")
        for size in (0, -1):
            with self.subTest(size=size), self.assertRaises(ValueError):
                sync.compare_blocks(source, target, block_size=size)

    @unittest.skipUnless(os.name == "posix", "需要 POSIX 权限位")
    def test_permissions_executable_and_mode_only_change_with_checksum(self):
        source = write_file(self.source, "run.sh", b"#!/bin/sh\n")
        source.chmod(0o751)
        target = self.target / source.name
        sync.sync_directories(self.source, self.target)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o751)
        source.chmod(0o640)
        preview = sync.sync_directories(self.source, self.target, dry_run=True, checksum=True)
        self.assertEqual(preview.modified, [source.name])
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o751)
        with patch("sync.transfer_file", side_effect=AssertionError("权限变更无需复制内容")):
            result = sync.sync_directories(self.source, self.target, checksum=True)
        self.assertEqual(result.bytes_written, 0)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o640)
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    @unittest.skipUnless(os.name == "posix", "需要 POSIX 权限位")
    def test_permissions_watch_picks_up_reverse_chmod_only(self):
        source = write_file(self.source, "script", b"script")
        source.chmod(0o640)
        target = self.target / source.name
        edited = False

        def edit_once(interval):
            nonlocal edited
            if edited:
                raise KeyboardInterrupt
            target.chmod(0o750)
            edited = True

        with patch("sync.time.sleep", side_effect=edit_once), patch("sys.stdout", StringIO()):
            sync.watch_directories(self.source, self.target, two_way=True, debounce=0)
        self.assertEqual(stat.S_IMODE(source.stat().st_mode), 0o750)
        self.assertEqual(sync.compare_directories(self.source, self.target, two_way=True), sync.DirectoryDiff([], [], []))

    @unittest.skipUnless(os.name == "posix", "需要 POSIX 权限位")
    def test_permissions_two_way_different_edits_use_conflict_policy(self):
        source = write_file(self.source, "script", b"script")
        target = self.target / source.name
        source.chmod(0o644)
        sync.sync_directories(self.source, self.target, two_way=True)
        source.chmod(0o755)
        target.chmod(0o640)
        diff = sync.sync_directories(self.source, self.target, two_way=True, conflict="target")
        self.assertEqual(diff.conflicts, [source.name])
        self.assertEqual(stat.S_IMODE(source.stat().st_mode), 0o640)
        self.assertEqual(sync.compare_directories(self.source, self.target, two_way=True), sync.DirectoryDiff([], [], []))

    @unittest.skipUnless(os.name == "posix", "需要 POSIX 权限位")
    def test_permissions_overwrite_readonly_and_leave_other_hard_links_untouched(self):
        source = write_file(self.source, "script", b"old")
        source.chmod(0o444)
        target = self.target / source.name
        sync.sync_directories(self.source, self.target)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o444)
        other = self.root / "other"
        os.link(target, other)
        source.chmod(0o755)
        sync.sync_directories(self.source, self.target)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o755)
        self.assertEqual(stat.S_IMODE(other.stat().st_mode), 0o444)
        target.chmod(0o444)
        source.write_bytes(b"new script")
        source.chmod(0o550)
        sync.sync_directories(self.source, self.target)
        self.assertEqual(target.read_bytes(), b"new script")
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o550)
        self.assertEqual(other.read_bytes(), b"old")

    def test_permissions_readonly_replace_retries_and_restores_on_failure(self):
        target = write_file(self.target, "data", b"old")
        staged = write_file(self.target, "staged", b"new")
        target.chmod(0o444)
        original_mode = stat.S_IMODE(target.stat().st_mode)
        replace = Path.replace

        def deny_readonly(path, destination):
            if not destination.stat().st_mode & stat.S_IWUSR:
                raise PermissionError("read-only")
            return replace(path, destination)

        with patch.object(Path, "replace", side_effect=PermissionError("locked")) as attempt:
            with self.assertRaisesRegex(PermissionError, "locked"):
                sync._replace_file(staged, target)
            self.assertEqual(attempt.call_count, 2)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), original_mode)
        self.assertEqual(target.read_bytes(), b"old")
        with patch.object(Path, "replace", deny_readonly):
            sync._replace_file(staged, target)
        self.assertEqual(target.read_bytes(), b"new")

    def test_permissions_readonly_retry_does_not_chmod_symlink_or_hard_link(self):
        outside = write_file(self.root, "outside", b"safe")
        link = self.target / "link"
        hard = self.target / "hard"
        self.make_link(link, outside)
        os.link(outside, hard)
        outside.chmod(0o444)
        staged = write_file(self.target, "staged", b"new")
        for path in (link, hard):
            with (
                self.subTest(path=path), patch.object(Path, "replace", side_effect=PermissionError("locked")),
                patch.object(Path, "chmod", side_effect=AssertionError("不得修改外部文件权限")),
                self.assertRaises(PermissionError),
            ):
                sync._replace_file(staged, path)
        self.assertEqual(outside.read_bytes(), b"safe")

    def test_sync_preserves_mtimes_and_leaves_an_empty_diff(self):
        write_file(self.source, "docs/new.txt", b"new")
        write_file(self.source, "changed.txt", b"after", LATER_NS)
        write_file(self.target, "changed.txt", b"before")

        self.run_cli("sync", "source", "target")
        for name in ("docs/new.txt", "changed.txt"):
            with self.subTest(name=name):
                source = self.source / name
                target = self.target / name
                self.assertEqual(target.read_bytes(), source.read_bytes())
                self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_incremental_sync_writes_one_block_for_a_four_byte_edit(self):
        contents = b"a" * (8 * 1024 * 1024)
        source = write_file(self.source, "large.bin", contents)
        target = write_file(self.target, "large.bin", contents)
        original_inode = target.stat().st_ino
        with source.open("r+b") as stream:
            stream.seek(len(contents) // 2 + 123)
            stream.write(b"EDIT")
        os.utime(source, ns=(LATER_NS, LATER_NS))

        result = sync.sync_directories(self.source, self.target)
        self.assertEqual(result.bytes_written, 65536)
        self.assertEqual(result.bytes_reused, len(contents) - 65536)
        self.assertNotEqual(target.stat().st_ino, original_inode)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertEqual(sync.sync_directories(self.source, self.target).bytes_written, 0)

    def test_incremental_sync_grows_and_truncates_partial_and_full_blocks(self):
        block = b"a" * sync.DEFAULT_BLOCK_SIZE
        cases = [
            (b"", b"new", 3),
            (b"prefix and old tail", b"prefix", 0),
            (block, block + b"tail", 4),
            (block + b"old", block + b"new tail", 8),
            (block + b"old", block + block + b"tail", len(block) + 4),
            (block + block + b"tail", block + b"new", 3),
            (block + b"longer", block + b"new", 3),
            (block + b"tail", block, 0),
            (block + b"tail", b"", 0),
        ]
        for index, (before, after, expected_bytes) in enumerate(cases):
            with self.subTest(before=len(before), after=len(after)):
                source = write_file(self.source, f"data-{index}", after)
                target = write_file(self.target, f"data-{index}", before)
                result = sync.sync_directories(self.source, self.target)
                self.assertEqual(result.bytes_written, expected_bytes)
                self.assertEqual(target.read_bytes(), after)
                self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)

    def test_incremental_sync_updates_only_mtime_for_identical_content(self):
        source = write_file(self.source, "data", b"same", LATER_NS)
        target = write_file(self.target, "data", b"same")
        result = sync.sync_directories(self.source, self.target)
        self.assertEqual(result.bytes_written, 0)
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)

    def test_incremental_sync_with_checksum_detects_an_edit_in_the_last_block(self):
        prefix = b"a" * sync.DEFAULT_BLOCK_SIZE
        source = write_file(self.source, "data", prefix + b"ABCD")
        target = write_file(self.target, "data", prefix + b"WXYZ")
        output = self.run_cli("sync", "source", "target", "--checksum")
        self.assertIn("实际写入：4 字节", output)
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_incremental_sync_counts_new_files_and_custom_sized_blocks(self):
        write_file(self.source, "new", b"12345")
        write_file(self.source, "data", b"abcdEFGHijkl", LATER_NS)
        target = write_file(self.target, "data", b"abcdefghijkl")
        output = self.run_cli("sync", "source", "target", "--block-size", "4")
        self.assertIn("实际写入：9 字节", output)
        self.assertEqual(target.read_bytes(), b"abcdEFGHijkl")
        self.assertEqual((self.target / "new").read_bytes(), b"12345")

    def test_disk_full_mid_update_preserves_completed_files_and_retries_only_failed_file(self):
        name = "docs/资料.bin"
        write_file(self.source, name, b"old version")
        obsolete = write_file(self.source, "obsolete", b"remove later")
        sync.sync_directories(self.source, self.target)
        state = sync.state_path(self.source, self.target)
        baseline = state.read_bytes()
        target = self.target / name
        original = sync.file_identity(target)
        obsolete.unlink()
        first = write_file(self.source, "first", b"done")
        source = write_file(self.source, name, b"AAAABBBBCCCC", LATER_NS)
        write_at = sync.write_at

        def fill_disk(stream, offset, data):
            if offset == 4:
                write_at(stream, offset, data[:2])
                raise OSError(errno.ENOSPC, "No space left on device")
            return write_at(stream, offset, data)

        command = [
            "sync.py", "sync", str(self.source), str(self.target), "--block-size", "4", "--delete", "--no-config",
        ]
        with (
            patch.object(sys, "argv", command), patch("sync.write_at", side_effect=fill_disk),
            patch("sys.stderr", StringIO()) as errors, self.assertRaises(SystemExit) as failure,
        ):
            sync.main()
        self.assertEqual(failure.exception.code, 1)
        self.assertIn(str(target), errors.getvalue())
        self.assertIn("磁盘空间不足", errors.getvalue())
        self.assertEqual(target.read_bytes(), b"old version")
        self.assertEqual(sync.file_identity(target), original)
        self.assertEqual(list(target.parent.iterdir()), [target])
        self.assertEqual(state.read_bytes(), baseline)
        self.assertTrue((self.target / "obsolete").exists())
        completed = self.target / first.name
        self.assertEqual(completed.read_bytes(), first.read_bytes())
        committed = sync.file_identity(completed)

        result = sync.sync_directories(self.source, self.target, block_size=4, delete=True)
        self.assertEqual(result.modified, [name])
        self.assertEqual(result.bytes_written, source.stat().st_size)
        self.assertEqual(sync.file_identity(completed), committed)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertFalse((self.target / "obsolete").exists())
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_disk_full_on_flush_discards_only_failed_new_file_checkpoint(self):
        source = write_file(self.source, "data", b"AAAABBBB")
        target = self.target / source.name
        other = sync.partial_paths(target, remote=True)
        other[0].parent.mkdir()
        for path in other:
            path.write_bytes(b"keep")
        with (
            patch("sync.os.fsync", side_effect=OSError(errno.ENOSPC, "disk full")),
            self.assertRaises(OSError) as failure,
        ):
            sync.sync_directories(self.source, self.target, block_size=4)
        self.assertEqual(failure.exception.errno, errno.ENOSPC)
        self.assertIn(str(target), str(failure.exception))
        self.assertFalse(target.exists())
        self.assertCountEqual(other[0].parent.iterdir(), other)
        for path in other:
            self.assertEqual(path.read_bytes(), b"keep")
        result = sync.sync_directories(self.source, self.target, block_size=4)
        self.assertEqual(result.bytes_resumed, 0)
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_short_write_to_data_or_progress_cleans_staging(self):
        write_file(self.source, "data", b"AAAABBBB")
        target = self.target / "data"
        open_partial = sync.open_partial

        def short_writer(path):
            stream = open_partial(path)
            if path == failing_path:
                write = stream.write
                stream.write = lambda data: write(data[:-1])
            return stream

        for failing_path in sync.partial_paths(target):
            with self.subTest(path=failing_path), patch("sync.open_partial", side_effect=short_writer):
                with self.assertRaisesRegex(OSError, "写入不完整") as failure:
                    sync.sync_directories(self.source, self.target, block_size=4)
                self.assertEqual(failure.exception.filename, str(target))
                self.assertEqual(list(self.target.iterdir()), [])

    def test_interrupted_update_keeps_original_and_resumes_before_partial_block(self):
        write_file(self.source, "data", b"AAAABBBB3333", LATER_NS)
        target = write_file(self.target, "data", b"1111222233334444")
        extra = write_file(self.target, "extra", b"keep")
        original_mtime = target.stat().st_mtime_ns
        write_at = sync.write_at

        def fail_second_block(stream, offset, data):
            if data == b"BBBB":
                write_at(stream, offset, data[:2])
                raise OSError("partial block")
            return write_at(stream, offset, data)

        with patch("sync.write_at", side_effect=fail_second_block):
            with self.assertRaisesRegex(OSError, "partial block"):
                sync.sync_directories(self.source, self.target, delete=True, block_size=4)
        self.assertEqual(target.read_bytes(), b"1111222233334444")
        self.assertEqual(target.stat().st_mtime_ns, original_mtime)
        self.assertEqual(extra.read_bytes(), b"keep")
        result = sync.sync_directories(self.source, self.target, block_size=4)
        self.assertEqual(result.bytes_resumed, 4)
        self.assertEqual(result.bytes_written, 4)
        self.assertEqual(result.bytes_reused, 4)
        self.assertEqual(target.read_bytes(), b"AAAABBBB3333")
        self.assertFalse((self.target / sync.PARTIAL_DIR).exists())

    def test_incremental_sync_does_not_modify_other_hard_links(self):
        write_file(self.source, "data", b"abcdEFGH", LATER_NS)
        target = write_file(self.target, "data", b"abcdefgh")
        other = self.root / "other"
        try:
            os.link(target, other)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建硬链接：{error}")
        sync.sync_directories(self.source, self.target, block_size=4)
        self.assertEqual(target.read_bytes(), b"abcdEFGH")
        self.assertEqual(other.read_bytes(), b"abcdefgh")

    def test_sync_creates_empty_directories_and_leaves_an_empty_diff(self):
        for name in ("empty", "nested/only/empty"):
            (self.source / name).mkdir(parents=True)

        self.run_cli("sync", "source", "target")
        for name in ("empty", "nested/only/empty"):
            with self.subTest(name=name):
                directory = self.target / name
                self.assertTrue(directory.is_dir())
                self.assertEqual(list(directory.iterdir()), [])
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_empty_directories_are_previewed_without_writes(self):
        (self.source / "pending").mkdir()
        for command in (("diff",), ("sync", "--dry-run", "--delete")):
            with self.subTest(command=command):
                output = self.run_cli(*command, "source", "target")
                self.assertIn("pending/", output)
                self.assertFalse((self.target / "pending").exists())

    def test_scan_diff_and_sync_at_sixteen_levels(self):
        directory = "/".join(f"level{level:02d}" for level in range(1, 17))
        name = f"{directory}/data.txt"
        original = write_file(self.source, name, b"deep file")
        (self.source / directory / "empty").mkdir()

        self.assertEqual([entry.path for entry in sync.scan_directory(self.source)], [name])
        self.assertEqual(sync.compare_directories(self.source, self.target).added, [name])
        self.run_cli("sync", "source", "target")
        copied = self.target / name
        self.assertEqual(copied.read_bytes(), original.read_bytes())
        self.assertEqual(copied.stat().st_mtime_ns, original.stat().st_mtime_ns)
        self.assertTrue((self.target / directory / "empty").is_dir())
        self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_empty_directory_sync_does_not_follow_target_symlinks(self):
        (self.source / "nested" / "empty").mkdir(parents=True)
        outside = self.root / "outside"
        outside.mkdir()
        try:
            (self.target / "nested").symlink_to(outside, target_is_directory=True)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")

        with self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(list(outside.iterdir()), [])

    def test_sync_only_deletes_extra_files_with_explicit_flag(self):
        write_file(self.source, "keep.txt", b"keep")
        extra = write_file(self.target, "archive/extra.txt", b"extra")

        self.run_cli("sync", "source", "target")
        self.assertEqual(extra.read_bytes(), b"extra")
        self.run_cli("sync", "source", "target", "--delete")
        self.assertFalse(extra.exists())
        self.assertTrue(extra.parent.is_dir())
        self.assertEqual((self.target / "keep.txt").read_bytes(), b"keep")

    def test_diff_and_delete_preview_leave_files_untouched(self):
        write_file(self.source, "new.txt", b"new")
        write_file(self.source, "changed.txt", b"after")
        original = write_file(self.target, "changed.txt", b"before")
        extra = write_file(self.target, "extra.txt", b"extra")

        for command in (("diff",), ("sync", "--dry-run", "--delete")):
            with self.subTest(command=command):
                output = self.run_cli(*command, "source", "target")
                for name in ("new.txt", "changed.txt", "extra.txt"):
                    self.assertIn(name, output)
                self.assertFalse((self.target / "new.txt").exists())
                self.assertEqual(original.read_bytes(), b"before")
                self.assertEqual(extra.read_bytes(), b"extra")

    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "需要 SIGKILL")
    def test_resume_after_process_kill_preserves_old_file_and_verifies_hash(self):
        child = """
import os
import signal
import sync

write_at = sync.write_at

def interrupt(stream, offset, data):
    if offset == 2 * 1024 * 1024:
        write_at(stream, offset, data[:123])
        os.kill(os.getpid(), signal.SIGKILL)
    return write_at(stream, offset, data)

sync.write_at = interrupt
sync.main()
"""
        contents = b"a" * (4 * 1024 * 1024) + b"end"
        source = write_file(self.source, "large.bin", contents, LATER_NS)
        target = self.target / "large.bin"
        for existing in (False, True):
            with self.subTest(existing=existing):
                if existing:
                    write_file(self.target, "large.bin", b"old target")
                extra = write_file(self.target, "extra", b"keep until success")
                result = subprocess.run(
                    [sys.executable, "-B", "-c", child, "sync", str(self.source), str(self.target), "--delete"],
                    cwd=SCRIPT.parent, capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)
                if existing:
                    self.assertEqual(target.read_bytes(), b"old target")
                else:
                    self.assertFalse(target.exists())
                partial, progress = sync.partial_paths(target)
                self.assertEqual(partial.stat().st_size, 2 * 1024 * 1024 + 123)
                self.assertTrue(progress.is_file())
                preview = self.run_cli("sync", "source", "target", "--delete", "--dry-run")
                self.assertNotIn(sync.PARTIAL_DIR, preview)
                self.assertTrue(extra.exists())
                output = self.run_cli("sync", "source", "target", "--delete")
                self.assertIn("断点续传跳过：2097152 字节", output)
                self.assertIn("实际写入：2097155 字节", output)
                self.assertEqual(target.read_bytes(), contents)
                self.assertEqual(sync.sha256_file(target), hashlib.sha256(contents).digest())
                self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
                self.assertFalse(extra.exists())
                self.assertFalse(partial.parent.exists())
                self.assertEqual(sync.compare_directories(self.source, self.target), sync.DirectoryDiff([], [], []))

    def test_resume_discards_corrupt_block_or_incomplete_progress(self):
        source = write_file(self.source, "data", b"AAAABBBBCCCC")
        target = self.target / "data"
        for damage, expected_offset in (("block", 4), ("progress", 8)):
            with self.subTest(damage=damage):
                with patch.object(Path, "replace", side_effect=OSError("interrupted before rename")):
                    with self.assertRaises(OSError):
                        sync.sync_directories(self.source, self.target, block_size=4)
                partial, progress = sync.partial_paths(target)
                if damage == "block":
                    with partial.open("r+b") as stream:
                        stream.seek(5)
                        stream.write(b"!")
                else:
                    with progress.open("r+b") as stream:
                        stream.truncate(progress.stat().st_size - 3)
                result = sync.sync_directories(self.source, self.target, block_size=4)
                self.assertEqual(result.bytes_resumed, expected_offset)
                self.assertEqual(result.bytes_written, 12 - expected_offset)
                self.assertEqual(target.read_bytes(), source.read_bytes())
                target.unlink()

    def test_resume_rejects_symlink_in_place_of_staging_directory(self):
        write_file(self.source, "data", b"new file")
        outside = self.root / "outside"
        outside.mkdir()
        try:
            (self.target / sync.PARTIAL_DIR).symlink_to(outside, target_is_directory=True)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"无法创建符号链接：{error}")
        with self.assertRaises(OSError):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(list(outside.iterdir()), [])
        self.assertFalse((self.target / "data").exists())

    def test_resume_restarts_when_source_or_block_size_changes(self):
        for change in ("source", "block_size"):
            with self.subTest(change=change):
                source = write_file(self.source, change, b"AAAABBBB")
                target = self.target / change
                with patch.object(Path, "replace", side_effect=OSError("interrupted before rename")):
                    with self.assertRaises(OSError):
                        sync.sync_directories(self.source, self.target, block_size=4)
                if change == "source":
                    write_file(self.source, change, b"CCCCDDDD", LATER_NS)
                result = sync.sync_directories(self.source, self.target, block_size=8 if change == "block_size" else 4)
                self.assertEqual(result.bytes_resumed, 0)
                self.assertEqual(result.bytes_written, 8)
                self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_source_change_by_another_process_retries_same_size_rewrite(self):
        size = 4 * sync.DEFAULT_BLOCK_SIZE
        source = write_file(self.source, "data", b"A" * size)
        target = write_file(self.target, "data", b"original")
        write_at = sync.write_at
        first_blocks = []

        def write_and_edit(stream, offset, data):
            written = write_at(stream, offset, data)
            if offset == 0:
                first_blocks.append(data[:1])
                self.assertEqual(target.read_bytes(), b"original")
                if len(first_blocks) == 1:
                    subprocess.run([
                        sys.executable, "-c",
                        "from pathlib import Path; path = Path('data'); "
                        "path.write_bytes(b'B' * path.stat().st_size)",
                    ], cwd=self.source, check=True, timeout=10)
            return written

        with patch("sync.write_at", side_effect=write_and_edit):
            result = sync.sync_directories(self.source, self.target)
        self.assertEqual(first_blocks, [b"A", b"B"])
        self.assertEqual(result.bytes_resumed, 0)
        self.assertEqual(target.read_bytes(), b"B" * size)
        self.assertEqual(target.stat().st_mtime_ns, source.stat().st_mtime_ns)
        self.assertFalse((self.target / sync.PARTIAL_DIR).exists())

    def test_source_change_on_both_attempts_keeps_original_and_skips_delete(self):
        source = write_file(self.source, "data", b"AAAABBBB")
        target = write_file(self.target, "data", b"original file")
        extra = write_file(self.target, "extra", b"keep")
        write_at = sync.write_at
        offsets = []

        def append_during_copy(stream, offset, data):
            offsets.append(offset)
            if offset == 0:
                with source.open("ab") as writer:
                    writer.write(b"CCCC")
            return write_at(stream, offset, data)

        with patch("sync.write_at", side_effect=append_during_copy):
            with self.assertRaisesRegex(sync.SourceChangedError, "源文件已变化.*重试.*data"):
                sync.sync_directories(self.source, self.target, delete=True, block_size=4)
        self.assertEqual(offsets, [0, 4, 0, 4, 8])
        self.assertEqual(target.read_bytes(), b"original file")
        self.assertEqual(extra.read_bytes(), b"keep")
        self.assertEqual(sync.partial_paths(target)[1].stat().st_size, 0)
        result = sync.sync_directories(self.source, self.target, delete=True, block_size=4)
        self.assertEqual(result.bytes_resumed, 0)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertFalse(extra.exists())

    def test_source_change_during_hash_verification_retries_truncation(self):
        source = write_file(self.source, "data", b"AAAABBBB")
        target = self.target / "data"
        digest = sync.sha256_file

        def truncate_before_hash(path):
            if path == source and path.stat().st_size == 8:
                self.assertFalse(target.exists())
                with path.open("r+b") as writer:
                    writer.truncate(3)
            return digest(path)

        with patch("sync.sha256_file", side_effect=truncate_before_hash):
            sync.sync_directories(self.source, self.target, block_size=4)
        self.assertEqual(target.read_bytes(), b"AAA")

    def test_source_change_during_fsync_detects_replacement_with_same_size_and_mtime(self):
        source = write_file(self.source, "data", b"AAAA")
        replacement = write_file(self.root, "replacement", b"BBBB")
        target = self.target / "data"
        fsync = os.fsync

        def replace_during_flush(descriptor):
            fsync(descriptor)
            if target.exists():
                self.assertEqual(target.read_bytes(), b"BBBB")
                return
            self.assertFalse(target.exists())
            if replacement.exists():
                replacement.replace(source)

        with patch("sync.os.fsync", side_effect=replace_during_flush) as flush:
            sync.sync_directories(self.source, self.target)
        self.assertEqual(flush.call_count, 3)
        self.assertEqual(target.read_bytes(), b"BBBB")

    def test_source_change_during_local_copy_stops_reusing_stale_content(self):
        source = write_file(self.source, "new", b"same")
        old = write_file(self.target, "old", b"same")
        reuse = sync.reuse_block

        def edit_after_reuse(*args):
            reuse(*args)
            source.write_bytes(b"updated")

        with patch("sync.reuse_block", side_effect=edit_after_reuse):
            sync.sync_directories(self.source, self.target)
        self.assertEqual(old.read_bytes(), b"same")
        self.assertEqual((self.target / "new").read_bytes(), b"updated")

    def test_source_change_during_direct_rename_restores_old_name(self):
        source = write_file(self.source, "new", b"same")
        old = write_file(self.target, "old", b"same")
        extra = write_file(self.target, "extra", b"keep")
        copystat = sync.shutil.copystat

        def edit_during_rename(original, destination):
            copystat(original, destination)
            source.write_bytes(b"updated")

        with patch("sync.shutil.copystat", side_effect=edit_during_rename):
            with self.assertRaisesRegex(sync.SourceChangedError, "重命名期间源文件已变化"):
                sync.sync_directories(self.source, self.target, delete=True)
        self.assertCountEqual(self.target.iterdir(), [old, extra])
        self.assertEqual(old.read_bytes(), b"same")

    def test_failed_hash_check_keeps_original_and_skips_deletion(self):
        source = write_file(self.source, "data", b"replacement")
        original = write_file(self.target, "data", b"original")
        extra = write_file(self.target, "extra", b"keep")
        write_at = sync.write_at

        def corrupt_write(stream, offset, data):
            return write_at(stream, offset, b"!" + data[1:])

        with patch("sync.write_at", side_effect=corrupt_write):
            with self.assertRaisesRegex(OSError, "校验失败"):
                sync.sync_directories(self.source, self.target, delete=True)
        self.assertEqual(original.read_bytes(), b"original")
        self.assertEqual(extra.read_bytes(), b"keep")
        result = sync.sync_directories(self.source, self.target)
        self.assertEqual(original.read_bytes(), source.read_bytes())
        backup = self.target / result.conflict_copies["data"]
        self.assertEqual(backup.read_bytes(), b"original")
        self.assertCountEqual(self.target.iterdir(), [original, extra, backup, self.target / sync.STATE_DIR])


if __name__ == "__main__":
    unittest.main()

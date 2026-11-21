"""Bounded local Git snapshot preparation for GitHub Work Items."""

from __future__ import annotations

import base64
import asyncio
import json
import os
import re
import shutil
import subprocess
import stat
import unicodedata
from pathlib import Path, PurePosixPath

from app.github.models import WorkItem


class GitWorkspaceError(RuntimeError):
    """Pinned Git workspace preparation failed closed."""


class GitWorkspaceSnapshotProvider:
    # GIT_CONFIG_COUNT is required to override repository-local Git hooks.
    MIN_GIT_VERSION = (2, 31, 0)
    MAX_FILES = 2_000
    MAX_FILE_BYTES = 100_000
    MAX_TOTAL_BYTES = 128 * 1024 * 1024
    MAX_TREE_OUTPUT = 8 * 1024 * 1024
    MAX_OBJECT_STORE_BYTES = 512 * 1024 * 1024
    MAX_GIT_FILES = 100_000
    MAX_GIT_DIRS = 20_000
    TIMEOUT_SECONDS = 30
    _WINDOWS_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                         *(f"LPT{i}" for i in range(1, 10))}

    def __init__(self, repository_store, workspaces):
        self.repository = repository_store
        self.workspaces = workspaces

    @staticmethod
    async def _run(argv: tuple[str, ...], *, timeout: int, max_output: int = 64 * 1024,
                   input_data: bytes | None = None) -> bytes:
        argv = tuple(argv)
        git_executable = None
        if argv and argv[0] == "git":
            selected_git = shutil.which("git")
            if selected_git is None:
                raise GitWorkspaceError("git_executable_unavailable")
            git_executable = str(Path(selected_git).resolve())
            argv = (git_executable, *argv[1:])
        path_entries = [os.defpath]
        if git_executable is not None:
            git_dir = Path(git_executable).parent
            path_entries.insert(0, str(git_dir))
            if os.name == "nt":
                install_dir = git_dir.parent
                for relative in ("mingw64/bin", "usr/bin"):
                    dependency_dir = install_dir / relative
                    if dependency_dir.is_dir():
                        path_entries.insert(0, str(dependency_dir))
        safe_path = os.pathsep.join(dict.fromkeys(
            entry for value in path_entries for entry in value.split(os.pathsep)
            if entry and entry != "."
        ))
        env = {"PATH": safe_path, "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
               "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_LAZY_FETCH": "1", "HOME": os.devnull,
               "GIT_CONFIG_COUNT": "7",
               "GIT_CONFIG_KEY_0": "uploadpack.packObjectsHook", "GIT_CONFIG_VALUE_0": "",
               "GIT_CONFIG_KEY_1": "uploadpack.advertiseRefsHook", "GIT_CONFIG_VALUE_1": "",
               "GIT_CONFIG_KEY_2": "core.hooksPath", "GIT_CONFIG_VALUE_2": os.devnull,
               "GIT_CONFIG_KEY_3": "core.fsmonitor", "GIT_CONFIG_VALUE_3": "false",
               "GIT_CONFIG_KEY_4": "core.attributesFile", "GIT_CONFIG_VALUE_4": os.devnull,
               "GIT_CONFIG_KEY_5": "credential.helper", "GIT_CONFIG_VALUE_5": "",
               "GIT_CONFIG_KEY_6": "protocol.ext.allow", "GIT_CONFIG_VALUE_6": "never"}
        for name in ("SystemRoot", "WINDIR", "TEMP", "TMP"):
            if os.environ.get(name):
                env[name] = os.environ[name]
        try:
            process = await asyncio.create_subprocess_exec(*argv, stdin=asyncio.subprocess.PIPE if input_data is not None else asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=env)
        except OSError as exc:
            raise GitWorkspaceError("git_operation_failed") from exc

        async def collect(stream, limit):
            output = bytearray()
            while True:
                chunk = await stream.read(min(64 * 1024, limit + 1 - len(output)))
                if not chunk:
                    return bytes(output)
                output.extend(chunk)
                if len(output) > limit:
                    raise GitWorkspaceError("git_output_limit_exceeded")

        stdout_task = asyncio.create_task(collect(process.stdout, max_output))
        stderr_task = asyncio.create_task(collect(process.stderr, 64 * 1024))

        async def stop_process():
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()
            for task in (stdout_task, stderr_task):
                task.cancel()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)

        try:
            if input_data is not None:
                process.stdin.write(input_data)
                await process.stdin.drain()
                process.stdin.close()
            await asyncio.wait_for(asyncio.gather(stdout_task, stderr_task, process.wait()), timeout=timeout)
        except asyncio.TimeoutError as exc:
            await stop_process()
            raise GitWorkspaceError("git_operation_timeout") from exc
        except GitWorkspaceError:
            await stop_process()
            raise
        except BaseException:
            await stop_process()
            raise
        if process.returncode != 0:
            raise GitWorkspaceError("git_operation_rejected")
        return stdout_task.result()

    async def prepare(self, item: WorkItem):
        try:
            async with asyncio.timeout(120):
                return await self._prepare(item)
        except TimeoutError as exc:
            raise GitWorkspaceError("git_snapshot_preparation_timeout") from exc

    async def _prepare(self, item: WorkItem):
        if not item.snapshot_id or not item.commit_sha or not item.profile_digest:
            raise GitWorkspaceError("work_item_context_not_pinned")
        await self._require_supported_git()
        binding = await self.repository.get_repository(item.repo_id)
        snapshot = await self.repository.get_snapshot(item.snapshot_id)
        if binding is None or snapshot is None or snapshot.repo_id != item.repo_id:
            raise GitWorkspaceError("pinned_repository_context_missing")
        if (snapshot.commit_sha != item.commit_sha or snapshot.profile_digest != item.profile_digest):
            raise GitWorkspaceError("pinned_context_conflict")
        try:
            original = await self.workspaces.get(binding.workspace_id)
        except (KeyError, ValueError, OSError) as exc:
            raise GitWorkspaceError("registered_repository_changed") from exc
        if original.mode != "original":
            raise GitWorkspaceError("registered_repository_not_original")
        source = original.repo_path
        metadata_path, original_metadata = self.workspaces._metadata(binding.workspace_id)
        source_identity = (original_metadata.get("device"), original_metadata.get("inode"))
        source_workspace = binding.workspace_id
        git_dir = (await self._run(("git", "-C", str(source), "rev-parse", "--absolute-git-dir"),
                            timeout=5)).decode().strip()
        if not Path(git_dir).is_dir():
            raise GitWorkspaceError("repository_git_dir_missing")
        if Path(git_dir).resolve() != (source / ".git").resolve() or (source / ".git").is_symlink():
            raise GitWorkspaceError("repository_git_dir_unsafe")
        git_dir_path = Path(git_dir).resolve()
        if not git_dir_path.is_relative_to(source.resolve()):
            raise GitWorkspaceError("repository_git_dir_unsafe")
        if (git_dir_path / "commondir").exists() or (git_dir_path / "objects" / "info" / "alternates").exists():
            raise GitWorkspaceError("repository_external_object_store")
        await self._check_git_dir(git_dir_path, "repository_git_dir_unsafe", "repository_object_store_too_large")
        commit = (await self._run(("git", "-C", str(source), "rev-parse", "--verify", f"{item.commit_sha}^{{commit}}"),
                           timeout=5)).decode().strip()
        tree = (await self._run(("git", "-C", str(source), "rev-parse", "--verify", f"{commit}^{{tree}}"),
                         timeout=5)).decode().strip()
        if commit != item.commit_sha or tree != snapshot.tree_sha:
            raise GitWorkspaceError("pinned_git_tree_mismatch")
        raw_tree = await self._run(("git", "-C", str(source), "ls-tree", "-rz", "--full-tree", "-r", commit),
                             timeout=self.TIMEOUT_SECONDS, max_output=self.MAX_TREE_OUTPUT)
        entries = []
        normalized_paths: dict[tuple[str, ...], tuple[str, ...]] = {}
        total = 0
        for record in raw_tree.split(b"\0"):
            if not record:
                continue
            try:
                header, raw_path = record.split(b"\t", 1)
                mode, object_type, object_id = header.decode("ascii").split(" ")
                path = raw_path.decode("utf-8")
            except (ValueError, UnicodeDecodeError) as exc:
                raise GitWorkspaceError("invalid_git_tree") from exc
            safe = PurePosixPath(path)
            if (safe.is_absolute() or "\\" in path or any(part in {"", ".", ".."} for part in path.split("/"))
                    or self.workspaces._blocked(Path(path))):
                raise GitWorkspaceError("unsafe_git_tree_path")
            parts = path.split("/")
            if any(any(character in '<>:"|?*' for character in part)
                   or part.endswith((".", " "))
                   or part.split(".", 1)[0].rstrip(" .").upper() in self._WINDOWS_RESERVED
                   or part.split(".", 1)[0].rstrip(" .").upper() in {"COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³"}
                   or any(ord(character) < 32 for character in part)
                   for part in parts):
                raise GitWorkspaceError("unsafe_git_tree_path")
            original_parts = []
            normalized_parts = []
            for part in parts:
                original_parts.append(part)
                normalized_parts.append(unicodedata.normalize("NFC", part).casefold())
                original_prefix = tuple(original_parts)
                normalized_prefix = tuple(normalized_parts)
                existing = normalized_paths.get(normalized_prefix)
                if existing is not None and existing != original_prefix:
                    raise GitWorkspaceError("unsafe_git_tree_path")
                normalized_paths[normalized_prefix] = original_prefix
            if mode not in {"100644", "100755"} or object_type != "blob":
                raise GitWorkspaceError("unsupported_git_tree_entry")
            size_text = (await self._run(("git", "-C", str(source), "cat-file", "-s", object_id), timeout=5, max_output=64)).decode().strip()
            try:
                size = int(size_text)
            except ValueError as exc:
                raise GitWorkspaceError("invalid_git_blob_size") from exc
            total += size
            if size > self.MAX_FILE_BYTES or total > self.MAX_TOTAL_BYTES or len(entries) >= self.MAX_FILES:
                raise GitWorkspaceError("git_tree_limit_exceeded")
            entries.append((path, object_id, mode, size))
        if len(entries) > self.MAX_FILES:
            raise GitWorkspaceError("git_tree_limit_exceeded")

        workspace = await self.workspaces.create_git_snapshot_workspace(
            source_repo_path=source, source_workspace_id=source_workspace,
            work_item_id=item.work_item_id, repo_id=item.repo_id, snapshot_id=item.snapshot_id,
            commit_sha=commit, tree_sha=tree, profile_digest=item.profile_digest)
        base = workspace.metadata_path.parent
        store = base / ".git-store"
        try:
            shutil.rmtree(workspace.repo_path)
            await self._run(("git", "init", "--bare", "--template=", str(store)),
                            timeout=5)
            await self._run(("git", "--git-dir", str(store), "fetch", "--depth=1", "--no-tags", "--no-recurse-submodules",                              "--", str(source), commit), timeout=self.TIMEOUT_SECONDS)
            await self._check_git_dir(store, "managed_git_store_unsafe", "managed_git_store_limit_exceeded")
            cloned_commit = (await self._run(("git", "--git-dir", str(store), "rev-parse", "--verify", f"{commit}^{{commit}}"), timeout=5)).decode().strip()
            cloned_tree = (await self._run(("git", "--git-dir", str(store), "rev-parse", "--verify", f"{cloned_commit}^{{tree}}"), timeout=5)).decode().strip()
            if cloned_commit != commit or cloned_tree != tree:
                raise GitWorkspaceError("cloned_git_tree_mismatch")
            await self._run(("git", "--git-dir", str(store), "worktree", "add", "--detach", "--no-checkout",
                       str(workspace.repo_path), commit), timeout=self.TIMEOUT_SECONDS)
            await self._run(("git", "-C", str(workspace.repo_path), "read-tree", commit), timeout=5)
            checkout = (await self._run(("git", "-C", str(workspace.repo_path), "rev-parse", "HEAD"), timeout=5)).decode().strip()
            if checkout != commit:
                raise GitWorkspaceError("worktree_commit_mismatch")
            metadata_path, metadata = self.workspaces._metadata(workspace.workspace_id)
            baseline = {}
            for path, object_id, mode, size in entries:
                data = await self._run(("git", "--git-dir", str(store), "cat-file", "blob", object_id),
                                 timeout=5, max_output=min(self.MAX_FILE_BYTES, self.workspaces.max_file_bytes))
                if len(data) != size:
                    raise GitWorkspaceError("worktree_file_size_mismatch")
                relative = PurePosixPath(path)
                target = workspace.repo_path.joinpath(*relative.parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                if not target.parent.resolve().is_relative_to(workspace.repo_path.resolve()):
                    raise GitWorkspaceError("unsafe_git_tree_path")
                if any(part.is_symlink() for part in (target.parent, *target.parent.parents) if part != workspace.repo_path.parent):
                    raise GitWorkspaceError("unsafe_git_tree_path")
                await self.workspaces.write_bytes(workspace.workspace_id, path, data)
                if mode == "100755":
                    target.chmod(0o755)
                actual_oid = (await self._run(("git", "--git-dir", str(store), "hash-object", "--stdin"),
                                       timeout=5, max_output=128, input_data=data)).decode().strip()
                if actual_oid != object_id:
                    raise GitWorkspaceError("worktree_blob_mismatch")
                baseline[path] = base64.b64encode(data).decode("ascii")
            actual_files = await self.workspaces.list_files(workspace.workspace_id)
            if actual_files != sorted(entry[0] for entry in entries):
                raise GitWorkspaceError("worktree_file_set_mismatch")
            metadata["baseline"] = baseline
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
            current = await self.workspaces.get(binding.workspace_id)
            current_meta = self.workspaces._metadata(binding.workspace_id)[1]
            if (current.repo_path != source or (current_meta.get("device"), current_meta.get("inode")) != source_identity):
                raise GitWorkspaceError("registered_repository_changed")
            return await self.workspaces.get(workspace.workspace_id)
        except BaseException as exc:
            try:
                await self.workspaces.cleanup(workspace.workspace_id)
            except Exception:
                shutil.rmtree(base, ignore_errors=True)
            if isinstance(exc, GitWorkspaceError):
                raise
            if isinstance(exc, (ValueError, OSError, subprocess.SubprocessError)):
                raise GitWorkspaceError("worktree_materialization_failed") from exc
            raise

    async def _require_supported_git(self) -> None:
        output = await self._run(("git", "--version"), timeout=5, max_output=128)
        match = re.match(rb"git version (\d+)\.(\d+)(?:\.(\d+))?", output.strip())
        if match is None:
            raise GitWorkspaceError("git_version_unrecognized")
        version = tuple(int(part or b"0") for part in match.groups())
        if version < self.MIN_GIT_VERSION:
            raise GitWorkspaceError("git_version_unsupported")

    async def _check_git_dir(self, root: Path, unsafe_code: str, limit_code: str) -> None:
        total = 0
        files_seen = 0
        directories_seen = 0
        entries_seen = 0
        pending = [root]
        try:
            while pending:
                directory = pending.pop()
                with os.scandir(directory) as entries:
                    for entry in entries:
                        entries_seen += 1
                        if entries_seen > self.MAX_GIT_FILES + self.MAX_GIT_DIRS:
                            raise GitWorkspaceError(limit_code)
                        if (entry.is_symlink()
                                or (hasattr(entry, "is_junction") and entry.is_junction())):
                            raise GitWorkspaceError(unsafe_code)
                        if entry.is_dir(follow_symlinks=False):
                            directories_seen += 1
                            if directories_seen > self.MAX_GIT_DIRS:
                                raise GitWorkspaceError(limit_code)
                            pending.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            info = entry.stat(follow_symlinks=False)
                            if not stat.S_ISREG(info.st_mode):
                                raise GitWorkspaceError(unsafe_code)
                            files_seen += 1
                            if files_seen > self.MAX_GIT_FILES:
                                raise GitWorkspaceError(limit_code)
                            total += info.st_size
                            if total > self.MAX_OBJECT_STORE_BYTES:
                                raise GitWorkspaceError(limit_code)
                        else:
                            raise GitWorkspaceError(unsafe_code)
                        if entries_seen % 256 == 0:
                            await asyncio.sleep(0)
        except OSError as exc:
            raise GitWorkspaceError(unsafe_code) from exc


__all__ = ["GitWorkspaceError", "GitWorkspaceSnapshotProvider"]

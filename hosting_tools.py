"""Helpers for hosting customer bots: reliable start/stop, safe file editing, .env handling.

Kept free of aiogram so it can be unit tested on its own (see tests/test_hosting_tools.py).
"""
import ast
import hashlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import psutil
from dotenv import dotenv_values

# ---------------------------------------------------------------------------------------------
# Process control
# ---------------------------------------------------------------------------------------------

def spawn(cmd, cwd, log_file, env):
    """Start a customer script in its OWN session / process group.

    This is what makes Stop reliable: every child the script spawns (node workers, subprocesses,
    daemonised helpers) stays in the group, so the whole group can be killed in one go.
    """
    kwargs = dict(cwd=str(cwd), stdout=log_file, stderr=subprocess.STDOUT,
                  stdin=subprocess.DEVNULL, env=env)
    if os.name != 'nt':
        kwargs['start_new_session'] = True
    return subprocess.Popen(cmd, **kwargs)


def _killpg(pgid, sig):
    if os.name == 'nt' or pgid <= 1 or pgid == os.getpgrp():
        return
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def terminate_tree(pid, grace=3.0):
    """Stop a process, its children and its whole process group. Returns True when nothing is left."""
    procs = []
    try:
        parent = psutil.Process(pid)
        procs = parent.children(recursive=True) + [parent]
    except psutil.NoSuchProcess:
        pass
    _killpg(pid, signal.SIGTERM)                  # polite stop for the whole group
    for p in procs:
        try:
            p.terminate()
        except psutil.NoSuchProcess:
            pass
    _, alive = psutil.wait_procs(procs, timeout=grace)
    if alive or _group_alive(pid):
        _killpg(pid, signal.SIGKILL)              # whatever ignored SIGTERM
        for p in alive:
            try:
                p.kill()
            except psutil.NoSuchProcess:
                pass
        _, alive = psutil.wait_procs(alive, timeout=2)
    return not alive


def _group_alive(pgid):
    if os.name == 'nt' or pgid <= 1 or pgid == os.getpgrp():
        return False
    try:
        os.killpg(pgid, 0)
        # a group of only zombies still answers; treat that as gone
        for p in psutil.process_iter(['pid', 'status']):
            try:
                if os.getpgid(p.info['pid']) == pgid and p.info['status'] != psutil.STATUS_ZOMBIE:
                    return True
            except (ProcessLookupError, PermissionError):
                continue
        return False
    except (ProcessLookupError, PermissionError):
        return False


def find_strays(folder, file_name, exclude_pids=()):
    """Processes that are still running `file_name` from `folder` (e.g. left over after a restart)."""
    folder = str(Path(folder).resolve())
    target = str(Path(folder) / file_name)
    me = os.getpid()
    skip = set(exclude_pids) | {me, os.getppid()}
    found = []
    for p in psutil.process_iter(['pid', 'cmdline']):
        try:
            pid = p.info['pid']
            cmd = p.info.get('cmdline') or []
            if pid in skip or not cmd:
                continue
            if target in cmd:
                found.append(p)
            elif file_name in [os.path.basename(c) for c in cmd[1:]]:
                try:
                    if os.path.realpath(p.cwd()) == folder:
                        found.append(p)
                except (psutil.AccessDenied, psutil.NoSuchProcess, OSError):
                    pass
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return found


def kill_strays(folder, file_name, exclude_pids=()):
    """Kill leftovers of this file. Returns how many process trees were killed."""
    n = 0
    for p in find_strays(folder, file_name, exclude_pids):
        try:
            terminate_tree(p.pid)
            n += 1
        except Exception:
            continue
    return n


# ---------------------------------------------------------------------------------------------
# Safe file editing
# ---------------------------------------------------------------------------------------------

EDITABLE_EXT = {'.py', '.js', '.json', '.txt', '.md', '.html', '.css', '.yml', '.yaml', '.toml',
                '.ini', '.cfg', '.csv', '.sql', '.sh', '.mjs', '.ts', '.xml'}
MAX_EDIT_BYTES = 300_000
HISTORY_DIR = '.history'
HISTORY_KEEP = 5


def file_id(name):
    """Short stable id for a file name (Telegram callback data is limited to 64 bytes)."""
    return hashlib.md5(name.encode('utf-8')).hexdigest()[:10]


def resolve_file_id(folder, fid):
    folder = Path(folder)
    try:
        for entry in os.scandir(folder):
            if entry.is_file() and file_id(entry.name) == fid:
                return entry.name
    except FileNotFoundError:
        pass
    return None


def is_editable(name):
    low = name.lower()
    return Path(low).suffix in EDITABLE_EXT or low in ('.env', 'requirements.txt', 'procfile')


def safe_child(folder, name):
    """Path of `name` inside `folder`, or None when the name tries to escape (../, absolute, subfolder)."""
    if not name or '/' in name or '\\' in name or name in ('.', '..') or '\x00' in name:
        return None
    folder = Path(folder).resolve()
    p = (folder / name).resolve()
    return p if p.parent == folder else None


def normalize_text(text):
    text = text.replace('\r\n', '\n').replace('\r', '\n').replace('\u2028', '\n')
    return text if text.endswith('\n') else text + '\n'


def validate_source(name, text):
    """Returns (ok, message). Never saves a file that cannot even be parsed."""
    ext = Path(name).suffix.lower()
    try:
        if ext == '.py':
            ast.parse(text, filename=name)
        elif ext == '.json':
            json.loads(text)
        elif ext in ('.js', '.mjs') and shutil.which('node'):
            with tempfile.TemporaryDirectory() as d:
                tmp = Path(d) / ('check' + ext)
                tmp.write_text(text, encoding='utf-8')
                r = subprocess.run(['node', '--check', str(tmp)], capture_output=True, text=True, timeout=15)
                if r.returncode != 0:
                    msg = (r.stderr or r.stdout).strip().splitlines()
                    msg = [m for m in msg if m.strip()][:6]
                    return False, "\n".join(m.replace(str(tmp), name) for m in msg)
    except SyntaxError as e:
        where = f"line {e.lineno}" if e.lineno else "somewhere"
        snippet = (e.text or '').strip()
        return False, f"{e.msg} ({where})" + (f"\n{snippet}" if snippet else "")
    except json.JSONDecodeError as e:
        return False, f"Invalid JSON: {e.msg} (line {e.lineno})"
    except subprocess.TimeoutExpired:
        return True, ''
    return True, ''


def join_parts(name, parts):
    """Telegram cuts long pasted text into several messages. Rebuild the original text.

    Python files are checked to pick the join (newline / nothing / space) that really parses.
    """
    if len(parts) == 1:
        return parts[0]
    candidates = ['\n', '', ' ']
    if Path(name).suffix.lower() in ('.py', '.json'):
        for sep in candidates:
            text = sep.join(parts)
            if validate_source(name, normalize_text(text))[0]:
                return text
    return '\n'.join(parts)


def atomic_write(path, text):
    path = Path(path)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    tmp.write_text(text, encoding='utf-8')
    os.replace(tmp, path)


def _history_dir(folder):
    d = Path(folder) / HISTORY_DIR
    d.mkdir(exist_ok=True)
    return d


def save_with_history(folder, name, text):
    """Write `text` to folder/name; the old version is kept so the edit can be undone."""
    target = safe_child(folder, name)
    if target is None:
        raise ValueError('bad file name')
    if target.exists():
        hist = _history_dir(folder)
        stamp = time.strftime('%Y%m%d-%H%M%S')
        shutil.copy2(target, hist / f"{name}.{stamp}.{int(time.time() * 1000) % 1000:03d}")
        old = sorted(hist.glob(f"{name}.*"), key=lambda p: p.stat().st_mtime, reverse=True)
        for p in old[HISTORY_KEEP:]:
            p.unlink(missing_ok=True)
    atomic_write(target, text)


def has_history(folder, name):
    d = Path(folder) / HISTORY_DIR
    return d.is_dir() and any(d.glob(f"{name}.*"))


def undo_last_edit(folder, name):
    """Put the previous version back (the current one is kept in history too). Returns True on success."""
    d = Path(folder) / HISTORY_DIR
    versions = sorted(d.glob(f"{name}.*"), key=lambda p: p.stat().st_mtime, reverse=True) if d.is_dir() else []
    if not versions:
        return False
    previous = versions[0]
    text = previous.read_text(encoding='utf-8', errors='replace')
    previous.unlink(missing_ok=True)
    target = safe_child(folder, name)
    if target is None:
        return False
    if target.exists():
        shutil.copy2(target, _history_dir(folder) / f"{name}.{time.strftime('%Y%m%d-%H%M%S')}.redo")
    atomic_write(target, text)
    return True


# ---------------------------------------------------------------------------------------------
# .env handling
# ---------------------------------------------------------------------------------------------
ENV_KEY_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


def parse_env_text(text, blocked=(), forbidden_value=None):
    """Parse KEY=VALUE text. Returns (clean_dict, skipped[(key, reason)])."""
    values = dotenv_values(stream=io.StringIO(text))
    clean, skipped = {}, []
    for k, v in values.items():
        if v is None:
            skipped.append((k, 'no value (use KEY=value)'))
        elif not ENV_KEY_RE.match(k):
            skipped.append((k, 'invalid name'))
        elif k.upper() in blocked:
            skipped.append((k, 'reserved name'))
        elif forbidden_value and forbidden_value in v:
            skipped.append((k, "contains the host bot's token"))
        else:
            clean[k] = v
    return clean, skipped


def dump_env(values):
    out = []
    for k, v in values.items():
        esc = v.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')
        out.append(f'{k}="{esc}"')
    return "\n".join(out) + ("\n" if out else "")


def merge_env(existing, text, blocked=(), forbidden_value=None):
    """Add/update KEY=value lines and remove keys written as `-KEY`. Returns (merged, skipped, removed, added_keys, requested_removals)."""
    removals = []
    keep_lines = []
    for line in text.splitlines():
        s = line.strip()
        if s.startswith('-') and ENV_KEY_RE.match(s[1:].strip()):
            removals.append(s[1:].strip())
        else:
            keep_lines.append(line)
    new_vals, skipped = parse_env_text("\n".join(keep_lines), blocked, forbidden_value)
    merged = dict(existing)
    merged.update(new_vals)
    removed = [k for k in removals if merged.pop(k, None) is not None]
    return merged, skipped, removed, list(new_vals), removals

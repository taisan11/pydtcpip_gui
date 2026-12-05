"""pydtcpip の Move 受信を TkEasyGUI から操作するシンプルな GUI。"""

from __future__ import annotations

import asyncio
import os
import queue
import re
import shlex
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Coroutine

import TkEasyGUI as eg
from pydtcpip import (
    Container,
    DeviceCredentials,
    DeviceStore,
    DLNAClient,
    DLNAError,
    DTCPClient,
    DubbingReceiver,
    FileSink,
    MediaServer,
    MoveResumeState,
    Recording,
    TimeRange,
)
from pydtcpip.events import (
    AuthenticationCompleted,
    AuthenticationStarted,
    MoveCancelled,
    MoveCompleted,
    MoveFinalizeRejected,
    MoveFinalized,
    MoveResumeRequired,
    SinkPersisted,
    TransferProgressed,
    TransferProtectionObserved,
    TransferReceived,
    TransferStarted,
)

DEFAULT_LOCATION = 'http://192.168.10.138:20003/description.xml'
DEFAULT_OUTPUT = Path.cwd() / 'recording.m2ts'
# PyInstaller 等で凍結された場合は exe と同じ場所の設定ファイルを使う。
CONFIG_PATH = (
    Path(sys.executable).resolve().with_name('pydtcpip_gui.toml')
    if getattr(sys, 'frozen', False)
    else Path(__file__).resolve().with_name('pydtcpip_gui.toml')
)
DEFAULT_PLAYER = 'ffplay -loglevel warning -autoexit -i pipe:0'
DEFAULT_PLAYER_FULLSCREEN = 'ffplay -loglevel warning -autoexit -fs -i pipe:0'
DEFAULT_RECEIVE_DIR = Path.cwd() / 'received'

# CLI と同じ検索ポートを使う（ファイアウォールで許可済みの可能性が高い）
SEARCH_PORT = 57000
BROWSE_PAGE_SIZE = 100
BROWSE_RETRIES = 2
HTTP_TIMEOUT = 30.0

LOG_LIMIT = 300
RECEIVE_INPUT_KEYS = ('-R-DIR-', '-R-IF-', '-R-PORT-', '-R-NAME-', '-R-SRC-')
# 受信が終わるまでは Move を取り消せる。確定処理が始まったら中断しない。
CANCELLABLE_EVENTS = frozenset({
    'media_info_received',
    'authentication_started',
    'peer_certificate_verified',
    'srm_received',
    'srm_sent',
    'proximity_check_responded',
    'authentication_completed',
    'transfer_started',
    'transfer_protection_observed',
    'transfer_progressed',
    'transfer_received',
})


class Cancelled(Exception):
    """ユーザーによる中断。"""


class PlayerClosed(Exception):
    """再生プレイヤーが終了した。"""


@dataclass
class AppConfig:
    """pydtcpip_gui.toml に保存する設定。"""

    location: str = DEFAULT_LOCATION
    output: str = str(DEFAULT_OUTPUT)
    credentials_file: str = ''
    data_dir: str = ''
    player: str = DEFAULT_PLAYER
    player_fullscreen: str = DEFAULT_PLAYER_FULLSCREEN
    receive_dir: str = str(DEFAULT_RECEIVE_DIR)
    receive_interface: str = '0.0.0.0'
    receive_port: int = 57000
    receive_name: str = 'pydtcpip'
    receive_sources: str = ''


@dataclass
class ReceiveSettings:
    """ダビング受けサーバーの起動設定。"""

    directory: Path
    interface: str
    port: int
    name: str
    sources: tuple[str, ...] = ()


def _toml_string(value: str) -> str:
    escaped = value.replace('\\', '\\\\').replace('"', '\\"')
    return f'"{escaped}"'


def load_config(path: Path = CONFIG_PATH) -> AppConfig:
    """設定ファイルを読み込む。存在しない・壊れている場合は既定値を使う。"""
    config = AppConfig()
    try:
        data = tomllib.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        return config
    except (OSError, tomllib.TOMLDecodeError):
        return config
    device = data.get('device')
    if isinstance(device, dict) and isinstance(device.get('location'), str) and device['location'].strip():
        config.location = device['location'].strip()
    transfer = data.get('transfer')
    if isinstance(transfer, dict) and isinstance(transfer.get('output'), str) and transfer['output'].strip():
        config.output = transfer['output'].strip()
    credentials = data.get('credentials')
    if isinstance(credentials, dict):
        for key in ('file', 'data_dir'):
            value = credentials.get(key)
            if isinstance(value, str):
                setattr(config, 'credentials_file' if key == 'file' else 'data_dir', value.strip())
    stream = data.get('stream')
    if isinstance(stream, dict):
        if isinstance(stream.get('player'), str) and stream['player'].strip():
            config.player = stream['player'].strip()
        if isinstance(stream.get('player_fullscreen'), str) and stream['player_fullscreen'].strip():
            config.player_fullscreen = stream['player_fullscreen'].strip()
    receive = data.get('receive')
    if isinstance(receive, dict):
        if isinstance(receive.get('directory'), str) and receive['directory'].strip():
            config.receive_dir = receive['directory'].strip()
        if isinstance(receive.get('interface'), str) and receive['interface'].strip():
            config.receive_interface = receive['interface'].strip()
        port = receive.get('port')
        if isinstance(port, int) and 0 <= port <= 65535:
            config.receive_port = port
        if isinstance(receive.get('name'), str) and receive['name'].strip():
            config.receive_name = receive['name'].strip()
        if isinstance(receive.get('sources'), str):
            config.receive_sources = receive['sources'].strip()
    return config


def save_config(config: AppConfig, path: Path = CONFIG_PATH) -> None:
    """設定ファイルを書き出す。"""
    text = (
        '# pydtcpip GUI の設定ファイル\n'
        '[device]\n'
        f'location = {_toml_string(config.location)}\n'
        '\n'
        '[transfer]\n'
        f'output = {_toml_string(config.output)}\n'
        '\n'
        '[credentials]\n'
        f'file = {_toml_string(config.credentials_file)}\n'
        f'data_dir = {_toml_string(config.data_dir)}\n'
        '\n'
        '[stream]\n'
        f'player = {_toml_string(config.player)}\n'
        f'player_fullscreen = {_toml_string(config.player_fullscreen)}\n'
        '\n'
        '[receive]\n'
        f'directory = {_toml_string(config.receive_dir)}\n'
        f'interface = {_toml_string(config.receive_interface)}\n'
        f'port = {config.receive_port}\n'
        f'name = {_toml_string(config.receive_name)}\n'
        f'sources = {_toml_string(config.receive_sources)}\n'
    )
    temp = path.with_name(f'{path.name}.tmp')
    try:
        temp.write_text(text, encoding='utf-8')
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


@dataclass
class DeviceSession:
    """接続中のデバイス。ワーカーのイベントループ上だけで触る。"""

    dlna: DLNAClient
    server: MediaServer


class AsyncWorker:
    """Tk のメインループとは別スレッドで asyncio イベントループを動かす。"""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, name='pydtcpip-loop', daemon=True)
        self._thread.start()

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def submit(self, coroutine: Coroutine[Any, Any, None]) -> Future[None]:
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop)

    def call_soon_threadsafe(self, callback: Callable[..., None], *args: Any) -> None:
        self._loop.call_soon_threadsafe(callback, *args)

    def stop(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)


def resume_path_for(output: Path) -> Path:
    return output.with_name(f'{output.name}.pydtcpip-resume.json')


_INVALID_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def sanitize_filename(name: str) -> str:
    """Windows でも使えるファイル名にする。"""
    cleaned = _INVALID_FILENAME_CHARS.sub('_', name).strip().strip('.')
    return (cleaned or 'recording')[:120]


def receive_output_path(directory: Path, recording: Recording) -> Path:
    """ダビング受けの保存先を決める。"""
    return directory / f'{recording.id[:8]}-{sanitize_filename(recording.title)}.m2ts'


def parse_duration_ms(value: str | None) -> int | None:
    """'H:MM:SS.mmm' 形式の時間をミリ秒にする。"""
    if not value:
        return None
    parts = value.strip().split(':')
    if len(parts) != 3:
        return None
    try:
        hours = int(parts[0])
        minutes = int(parts[1])
        seconds = float(parts[2])
    except ValueError:
        return None
    if hours < 0 or not 0 <= minutes < 60 or not 0 <= seconds < 60:
        return None
    return int((hours * 3600 + minutes * 60 + seconds) * 1000)


def format_ms(value: int) -> str:
    total_seconds = max(0, value) // 1000
    return f'{total_seconds // 3600}:{total_seconds % 3600 // 60:02d}:{total_seconds % 60:02d}'


def split_player_command(command: str) -> list[str]:
    """プレイヤーコマンドを実行ファイルと引数に分割する。"""
    if os.name != 'nt':
        return shlex.split(command)
    parts = shlex.split(command, posix=False)
    cleaned: list[str] = []
    for part in parts:
        if len(part) >= 2 and part[0] == '"' and part[-1] == '"':
            part = part[1:-1]
        cleaned.append(part)
    return cleaned


def _win_find_player_window(pid: int, timeout: float = 3.0) -> int | None:
    """プレイヤーの可視トップレベルウィンドウを探す。"""
    if os.name != 'nt':
        return None
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found: list[tuple[int, int]] = []

        @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
        def enum_proc(hwnd: int, _lparam: int) -> bool:
            process_id = wintypes.DWORD()
            user32.GetWindowThreadProcessId(hwnd, ctypes.byref(process_id))
            if process_id.value == pid and user32.IsWindowVisible(hwnd):
                rect = wintypes.RECT()
                user32.GetWindowRect(hwnd, ctypes.byref(rect))
                area = (rect.right - rect.left) * (rect.bottom - rect.top)
                if area > 1000:
                    found.append((area, hwnd))
            return True

        user32.EnumWindows(enum_proc, 0)
        if found:
            found.sort(reverse=True)
            return found[0][1]
        time.sleep(0.1)
    return None


def _win_embed_window(child: int, parent: int) -> bool:
    """プレイヤーのウィンドウを Tk のフレーム内に埋め込む。"""
    if os.name != 'nt':
        return False
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    ws_child = 0x40000000
    ws_popup = 0x80000000
    ws_caption = 0x00C00000
    ws_thickframe = 0x00040000
    style = user32.GetWindowLongW(child, -16)
    style = (style & ~(ws_popup | ws_caption | ws_thickframe)) | ws_child
    user32.SetWindowLongW(child, -16, style)
    ex_style = user32.GetWindowLongW(child, -20)
    user32.SetWindowLongW(child, -20, ex_style & ~0x00040000)  # WS_EX_APPWINDOW
    user32.SetParent(child, parent)
    if user32.GetParent(child) != parent:
        return False
    rect = wintypes.RECT()
    user32.GetClientRect(parent, ctypes.byref(rect))
    user32.SetWindowPos(
        child, 0, 0, 0, rect.right, rect.bottom,
        0x0020 | 0x0040 | 0x0004,  # SWP_FRAMECHANGED | SWP_SHOWWINDOW | SWP_NOZORDER
    )
    user32.ShowWindow(child, 5)  # SW_SHOW
    return True


def _win_resize_embedded(child: int, parent: int) -> None:
    if os.name != 'nt':
        return
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    rect = wintypes.RECT()
    user32.GetClientRect(parent, ctypes.byref(rect))
    user32.SetWindowPos(
        child, 0, 0, 0, rect.right, rect.bottom,
        0x0004 | 0x0010 | 0x0040,  # SWP_NOZORDER | SWP_NOACTIVATE | SWP_SHOWWINDOW
    )


def format_entry(entry: Container | Recording) -> str:
    if isinstance(entry, Container):
        count = f' ({entry.child_count})' if entry.child_count is not None else ''
        return f'📁 {entry.title}{count}'
    label = ' / '.join(part for part in (entry.date, entry.channel_name) if part)
    return f'🎬 {label}  {entry.title}' if label else f'🎬 {entry.title}'


class App:
    """GUI 本体。UI の更新はすべて Tk スレッドで行い、ワーカーとはキューで通信する。"""

    def __init__(self) -> None:
        self.worker = AsyncWorker()
        self.messages: queue.Queue[tuple[Any, ...]] = queue.Queue()
        self.config = load_config()
        self.config_path = CONFIG_PATH
        self.credentials_file = self.config.credentials_file
        self.data_dir = self.config.data_dir
        # ワーカーのイベントループ上でのみ読み書きする
        self.session: DeviceSession | None = None
        self.path: list[tuple[str, str]] = [('0', 'ルート')]
        self._browse_base_path: list[tuple[str, str]] = [('0', 'ルート')]
        self.entries: list[Container | Recording] = []
        self.output_dir = (
            Path(self.config.output).expanduser().parent
            if Path(self.config.output).expanduser().parent.is_dir()
            else DEFAULT_OUTPUT.parent
        )
        self.busy = False
        self.closing = False
        self.cancel_event = threading.Event()
        self.mode = 'move'
        self.play_messages: queue.Queue[tuple[Any, ...]] = queue.Queue()
        self._play_cancel = threading.Event()
        self._play_pause = threading.Event()
        self._play_lock = threading.Lock()
        self._play_request: tuple[str, Any] | None = None
        self._play_player: subprocess.Popen[bytes] | None = None
        self._play_fullscreen = False
        self._play_position_ms = 0
        self._play_total_ms: int | None = None
        self._play_bitrate: int | None = None
        self._play_dragging = False
        self._play_video_hwnd: int | None = None
        self._play_child_hwnd: int | None = None
        self._play_embedded: bool | None = None
        self._play_window_fullscreen = False
        self._play_generation = 0
        self.receive_messages: queue.Queue[tuple[Any, ...]] = queue.Queue()
        self.receive_running = False
        self.receive_pending = False
        self._receiver_stop_event: asyncio.Event | None = None
        self._receiver_stop_requested = False
        self._receive_outputs: dict[str, Path] = {}
        self.log_lines: list[str] = []
        self.window = self._build_window()

        # 初回起動時に設定ファイルを作成する
        if not self.config_path.exists():
            try:
                save_config(self.config, self.config_path)
            except OSError:
                pass

        # フォルダをダブルクリックでも開けるようにする
        listbox = self.window['-RECORDINGS-'].widget
        listbox.bind('<Double-Button-1>', self._on_list_double_click)
        listbox.bind('<Return>', lambda _event: self._on_open())

    # ------------------------------------------------------------------ layout
    def _build_window(self) -> eg.Window:
        layout = [
            [
                eg.Text('デバイス'),
                eg.Input(self.config.location, key='-LOCATION-', expand_x=True),
                eg.Button('検索', key='-DISCOVER-'),
                eg.Button('接続', key='-CONNECT-'),
            ],
            [
                eg.HSeparator(),
            ],
            [
                eg.Button('上へ', key='-UP-', disabled=True),
                eg.Text('ルート', key='-PATH-', expand_x=True),
                eg.Push(),
                eg.Text('0 件', key='-COUNT-'),
            ],
            [
                eg.Listbox(
                    [],
                    key='-RECORDINGS-',
                    height=11,
                    enable_events=True,
                    expand_x=True,
                    expand_y=True,
                ),
            ],
            [
                eg.Radio(
                    'Move（保存）',
                    group_id='mode',
                    default=True,
                    key='-MODE-MOVE-',
                    enable_events=True,
                ),
                eg.Radio('ストリーム閲覧', group_id='mode', key='-MODE-STREAM-', enable_events=True),
                eg.Push(),
                eg.Button('受信モード...', key='-RECEIVE-MODE-'),
            ],
            [
                eg.Button('開く', key='-OPEN-', disabled=True),
                eg.Push(),
                eg.Text('保存先'),
                eg.Input(str(self.config.output), key='-OUTPUT-', expand_x=True, size=(40, 1)),
                eg.Button('参照...', key='-BROWSE-'),
            ],
            [
                eg.HSeparator(),
            ],
            [
                eg.Progressbar((0, 100), key='-PROGRESS-', expand_x=True),
            ],
            [
                eg.Button('Move 開始', key='-START-', disabled=True),
                eg.Button('中止', key='-CANCEL-', disabled=True),
                eg.Button('設定...', key='-SETTINGS-'),
                eg.Push(),
                eg.Text('検索するか URL を入力して接続してください', key='-STATUS-', expand_x=True),
            ],
            [
                eg.Multiline(
                    '',
                    key='-LOG-',
                    size=(80, 9),
                    readonly=True,
                    autoscroll=True,
                    expand_x=True,
                    expand_y=True,
                ),
            ],
        ]
        return eg.Window('pydtcpip - DTCP-IP 受信', layout, size=(900, 680), resizable=True)

    # ------------------------------------------------------------------- utils
    def _emit(self, *message: Any) -> None:
        """ワーカースレッドから UI スレッドへメッセージを送る。"""
        self.messages.put(message)

    def _emit_receive(self, *message: Any) -> None:
        self.receive_messages.put(message)

    def _emit_play(self, *message: Any) -> None:
        self.play_messages.put(message)

    def _request_play(self, kind: str, value: Any) -> None:
        with self._play_lock:
            self._play_request = (kind, value)

    def _take_play_request(self) -> tuple[str, Any] | None:
        with self._play_lock:
            request = self._play_request
            self._play_request = None
        return request

    def _append_log(self, text: str) -> None:
        self.log_lines.append(f'[{time.strftime("%H:%M:%S")}] {text}')
        del self.log_lines[:-LOG_LIMIT]
        self.window['-LOG-'].update(text='\n'.join(self.log_lines))

    def _set_busy(self, busy: bool, status: str | None = None, *, cancellable: bool = False) -> None:
        self.busy = busy
        self.window['-DISCOVER-'].update(disabled=busy)
        self.window['-CONNECT-'].update(disabled=busy)
        self.window['-SETTINGS-'].update(disabled=busy)
        self.window['-RECEIVE-MODE-'].update(disabled=busy)
        self.window['-MODE-MOVE-'].update(disabled=busy)
        self.window['-MODE-STREAM-'].update(disabled=busy)
        self.window['-CANCEL-'].update(disabled=not (busy and cancellable))
        self._apply_mode()
        self._update_action_buttons()
        if status is not None:
            self.window['-STATUS-'].update(text=status)

    def _apply_mode(self) -> None:
        is_stream = self.mode == 'stream'
        self.window['-OUTPUT-'].update(disabled=self.busy or is_stream)
        self.window['-BROWSE-'].update(disabled=self.busy or is_stream)
        self.window['-START-'].update(text='再生開始' if is_stream else 'Move 開始')

    def _on_mode_change(self) -> None:
        self.mode = 'stream' if self.window['-MODE-STREAM-'].get() else 'move'
        self._apply_mode()
        if not self.busy:
            self.window['-STATUS-'].update(
                text='ストリーム閲覧: 保存せずプレイヤーで再生します。'
                if self.mode == 'stream'
                else 'Move（保存）: 元の番組から1コピー消費します。'
            )

    def _selected_entry(self) -> Container | Recording | None:
        index = self.window['-RECORDINGS-'].get_cursor_index()
        if 0 <= index < len(self.entries):
            return self.entries[index]
        return None

    def _update_action_buttons(self) -> None:
        entry = self._selected_entry()
        self.window['-UP-'].update(disabled=self.busy or len(self.path) <= 1)
        self.window['-OPEN-'].update(disabled=self.busy or not isinstance(entry, Container))
        self.window['-START-'].update(disabled=self.busy or not isinstance(entry, Recording))

    def _show_entries(self, entries: list[Container | Recording]) -> None:
        self.entries = entries
        self.window['-RECORDINGS-'].update(values=[format_entry(entry) for entry in entries])
        self.window['-COUNT-'].update(text=f'{len(entries)} 件')
        self.window['-PATH-'].update(text=' / '.join(title for _, title in self.path))

    def _drain_messages(self) -> None:
        while True:
            try:
                message = self.messages.get_nowait()
            except queue.Empty:
                return
            self._handle_message(message)

    def _handle_message(self, message: tuple[Any, ...]) -> None:
        kind = message[0]
        if kind == 'log':
            self._append_log(message[1])
        elif kind == 'status':
            self.window['-STATUS-'].update(text=message[1])
        elif kind == 'progress':
            self.window['-PROGRESS-'].update(value=message[1])
        elif kind == 'count':
            self.window['-COUNT-'].update(text=f'{message[1]} 件')
            self.window['-STATUS-'].update(text=f'読み込み中… {message[1]} / {message[2]} 件')
        elif kind == 'devices':
            self._on_devices(message[1], message[2])
        elif kind == 'connect':
            self._on_connected(message[1], message[2], message[3])
        elif kind == 'browse':
            self._on_browsed(message[1], message[2])
        elif kind == 'transfer':
            self._on_transfer_finished(message[1], message[2], message[3])

    # ------------------------------------------------------------------ actions
    def _on_discover(self) -> None:
        if self.busy:
            return
        self._set_busy(True, 'デバイスを検索しています…')
        self._append_log('デバイスを検索しています…')
        self.worker.submit(self._discover())

    def _on_devices(self, servers: list[MediaServer] | None, error: str | None) -> None:
        if error is not None:
            self._set_busy(False, '検索に失敗しました')
            self._append_log(f'❌ {error}')
            if not self.closing:
                eg.popup_error(error, title='デバイス検索')
            return
        assert servers is not None
        self._set_busy(False, f'{len(servers)} 台のデバイスが見つかりました')
        if not servers:
            self._append_log('❌ レコーダーが見つかりませんでした。')
            if not self.closing:
                eg.popup_warning(
                    'レコーダーが見つかりませんでした。\n\n'
                    '・レコーダーが同じネットワークに接続されているか確認してください。\n'
                    f'・Windows ファイアウォールで UDP {SEARCH_PORT} の受信が許可されているか確認してください。\n'
                    '・URL を直接入力して「接続」することもできます。',
                    title='デバイス検索',
                )
            return
        self._append_log(f'{len(servers)} 台のデバイスが見つかりました。')
        labels = [
            f'{server.description.friendly_name} / {server.description.model_name}  —  {server.description.location}'
            for server in servers
        ]
        choice = eg.popup_listbox(
            labels,
            message='接続するレコーダーを選択してください',
            title='デバイス検索',
            default_index=0,
            size=(70, min(10, max(3, len(labels)))),
        )
        if choice is None:
            return
        server = servers[labels.index(choice)]
        self.window['-LOCATION-'].update(text=server.description.location)
        self._append_log(f'選択: {server.description.friendly_name}')
        self._on_connect()

    def _on_settings(self) -> None:
        """証明書ファイルとデータフォルダを選択する設定ダイアログ。"""
        if self.busy:
            return
        default_store = DeviceStore()
        default_credentials = default_store.data_dir / 'credentials.env'
        credentials_value = self.credentials_file or (
            str(default_credentials) if default_credentials.exists() else ''
        )
        data_value = self.data_dir or str(default_store.data_dir)
        player_value = self.config.player or DEFAULT_PLAYER
        player_fullscreen_value = self.config.player_fullscreen or DEFAULT_PLAYER_FULLSCREEN
        layout = [
            [eg.Text('証明書ファイル (credentials.env)', font=('', 11, 'bold'))],
            [
                eg.Input(credentials_value, key='-CRED-', expand_x=True),
                eg.FileBrowse(
                    '参照...',
                    target_key='-CRED-',
                    title='証明書ファイルを選択',
                    file_types=[('env ファイル', '*.env'), ('すべてのファイル', '*.*')],
                ),
            ],
            [
                eg.Text(
                    'PYDTCPIP_CERTIFICATE（証明書）と PYDTCPIP_PRIVATE_KEY（秘密鍵）を記載した .env ファイル。'
                    '空欄の場合は既定の場所を使用します。',
                    color='gray',
                )
            ],
            [eg.Text('データフォルダ (SRM の保存先)', font=('', 11, 'bold'))],
            [
                eg.Input(data_value, key='-DATA-', expand_x=True),
                eg.FolderBrowse('参照...', target_key='-DATA-', title='データフォルダを選択'),
            ],
            [eg.Text('空欄の場合は OS の既定フォルダを使用します。', color='gray')],
            [eg.Text('プレイヤーコマンド', font=('', 11, 'bold'))],
            [eg.Input(player_value, key='-PLAYER-', expand_x=True)],
            [eg.Text(f'例: {DEFAULT_PLAYER}（実行ファイルと引数で指定。シェル演算子は使えません）', color='gray')],
            [eg.Text('全画面用プレイヤーコマンド（埋め込みに失敗した場合）', font=('', 11, 'bold'))],
            [eg.Input(player_fullscreen_value, key='-PLAYER-FS-', expand_x=True)],
            [eg.Text(f'例: {DEFAULT_PLAYER_FULLSCREEN}', color='gray')],
            [eg.HSeparator()],
            [eg.Text(f'設定ファイル: {self.config_path}', color='gray', expand_x=True)],
            [eg.Push(), eg.Button('保存', key='-SAVE-'), eg.Button('キャンセル', key='-CANCEL-')],
        ]
        with eg.Window('設定', layout, modal=True, size=(800, 520)) as win:
            for event, values in win.event_iter():
                if event in (eg.WINDOW_CLOSED, '-CANCEL-'):
                    return
                if event == '-SAVE-':
                    self.credentials_file = str(values.get('-CRED-') or '').strip()
                    self.data_dir = str(values.get('-DATA-') or '').strip()
                    self.config.player = str(values.get('-PLAYER-') or '').strip() or DEFAULT_PLAYER
                    self.config.player_fullscreen = (
                        str(values.get('-PLAYER-FS-') or '').strip() or DEFAULT_PLAYER_FULLSCREEN
                    )
                    if self.credentials_file and not self._validate_credentials():
                        return
                    if self._persist_config():
                        self._append_log(f'設定を保存しました: {self.config_path}')
                        self.window['-STATUS-'].update(text='設定を保存しました')
                    return

    def _validate_credentials(self) -> bool:
        """設定された証明書ファイルを読み込めるか確認する。"""
        try:
            data_dir = Path(self.data_dir).expanduser() if self.data_dir else None
            DeviceStore(data_dir).load_credentials(Path(self.credentials_file).expanduser())
        except Exception as ex:
            return eg.popup_yes_no(
                f'証明書を読み込めませんでした:\n{ex}\n\nこのまま保存しますか？',
                title='設定',
            ) == 'Yes'
        return True

    def _request_receive_stop(self) -> None:
        self._receiver_stop_requested = True
        event = self._receiver_stop_event
        if event is not None:
            try:
                # asyncio.Event は別スレッドから直接 set しない
                self.worker.call_soon_threadsafe(event.set)
            except RuntimeError:
                pass

    def _on_receive_mode(self) -> None:
        """ダビング受け（レコーダーからの送り出し）モードのウィンドウ。"""
        if self.busy:
            return
        if self.receive_pending:
            eg.popup_warning('受信サーバーは既に動作しています。', title='受信モード')
            return
        layout = [
            [eg.Text('保存先フォルダ', font=('', 11, 'bold'))],
            [
                eg.Input(self.config.receive_dir, key='-R-DIR-', expand_x=True),
                eg.FolderBrowse('参照...', target_key='-R-DIR-', title='保存先フォルダを選択'),
            ],
            [eg.Text('待ち受け設定', font=('', 11, 'bold'))],
            [
                eg.Text('インターフェース'),
                eg.Input(self.config.receive_interface, key='-R-IF-', size=(16, 1)),
                eg.Text('ポート'),
                eg.Input(str(self.config.receive_port), key='-R-PORT-', size=(7, 1)),
                eg.Text('表示名'),
                eg.Input(self.config.receive_name, key='-R-NAME-', size=(16, 1)),
            ],
            [
                eg.Text('許可する送信元 (任意)'),
                eg.Input(self.config.receive_sources, key='-R-SRC-', expand_x=True),
                eg.Text('カンマ区切り'),
            ],
            [
                eg.Text(
                    'レコーダーのダビング先一覧に「表示名」が表示されます。停止するまで待ち受けます。\n'
                    'Windows ファイアウォールでは UDP 1900 と TCP 57000 の受信を許可してください。',
                    color='gray',
                )
            ],
            [eg.HSeparator()],
            [
                eg.Button('待ち受け開始', key='-R-START-'),
                eg.Button('停止', key='-R-STOP-', disabled=True),
                eg.Push(),
                eg.Text('停止中', key='-R-STATUS-', expand_x=True),
            ],
            [eg.Progressbar((0, 100), key='-R-PROGRESS-', expand_x=True)],
            [eg.Text('受信ログ')],
            [
                eg.Multiline(
                    '',
                    key='-R-LOG-',
                    size=(80, 10),
                    readonly=True,
                    autoscroll=True,
                    expand_x=True,
                    expand_y=True,
                )
            ],
            [eg.Push(), eg.Button('閉じる', key='-R-CLOSE-')],
        ]
        win = eg.Window('受信モード（ダビング受け）', layout, size=(860, 560), resizable=True)
        log_lines: list[str] = []

        def append_log(text: str) -> None:
            log_lines.append(f'[{time.strftime("%H:%M:%S")}] {text}')
            del log_lines[:-LOG_LIMIT]
            win['-R-LOG-'].update(text='\n'.join(log_lines))

        try:
            while win.is_alive():
                event, _values = win.read(timeout=100)
                self._drain_receive_messages(win, append_log)
                if event in (eg.WINDOW_CLOSED, '-R-CLOSE-'):
                    if self._confirm_close_receive(win, append_log):
                        break
                    continue
                if event == '-R-START-':
                    self._start_receive(win, append_log)
                elif event == '-R-STOP-':
                    win['-R-STOP-'].update(disabled=True)
                    win['-R-STATUS-'].update(text='停止しています…')
                    append_log('停止しています…')
                    self._request_receive_stop()
        finally:
            self._request_receive_stop()
            win.close()

    def _start_receive(self, win: eg.Window, append_log: Callable[[str], None]) -> None:
        directory_text = win['-R-DIR-'].get().strip()
        if directory_text == '':
            eg.popup_error('保存先フォルダを指定してください。', title='受信モード')
            return
        port_text = win['-R-PORT-'].get().strip()
        if not port_text.isdecimal() or not 0 <= int(port_text) <= 65535:
            eg.popup_error('ポートは 0〜65535 の数値で指定してください。', title='受信モード')
            return
        interface = win['-R-IF-'].get().strip() or '0.0.0.0'
        name = win['-R-NAME-'].get().strip() or 'pydtcpip'
        sources_text = win['-R-SRC-'].get().strip()
        sources = tuple(source.strip() for source in sources_text.split(',') if source.strip())
        self.config.receive_dir = directory_text
        self.config.receive_interface = interface
        self.config.receive_port = int(port_text)
        self.config.receive_name = name
        self.config.receive_sources = sources_text
        self._persist_config()
        self.receive_pending = True
        self._receiver_stop_requested = False
        win['-R-START-'].update(disabled=True)
        win['-R-STOP-'].update(disabled=False)
        win['-R-STATUS-'].update(text='起動しています…')
        win['-R-PROGRESS-'].update(value=0)
        for key in RECEIVE_INPUT_KEYS:
            win[key].update(disabled=True)
        append_log(f'待ち受けを開始しています: {name} / ポート {port_text}')
        settings = ReceiveSettings(
            directory=Path(directory_text).expanduser(),
            interface=interface,
            port=int(port_text),
            name=name,
            sources=sources,
        )
        self.worker.submit(self._receive_service(settings))

    def _drain_receive_messages(self, win: eg.Window, append_log: Callable[[str], None]) -> None:
        while True:
            try:
                message = self.receive_messages.get_nowait()
            except queue.Empty:
                return
            kind = message[0]
            if kind == 'log':
                append_log(message[1])
            elif kind == 'status':
                win['-R-STATUS-'].update(text=message[1])
            elif kind == 'progress':
                win['-R-PROGRESS-'].update(value=message[1])
            elif kind == 'listening':
                self.receive_running = True
                win['-R-START-'].update(disabled=True)
                win['-R-STOP-'].update(disabled=False)
                win['-R-STATUS-'].update(text=f'待ち受け中: {message[1]}')
                append_log(f'待ち受けを開始しました: {message[1]}')
            elif kind == 'error':
                append_log(f'❌ {message[1]}')
                win['-R-STATUS-'].update(text='エラー')
                if not self.closing:
                    eg.popup_error(message[1], title='受信モード')
            elif kind == 'stopped':
                was_pending = self.receive_pending
                self.receive_pending = False
                self.receive_running = False
                win['-R-START-'].update(disabled=False)
                win['-R-STOP-'].update(disabled=True)
                win['-R-STATUS-'].update(text='停止しました')
                for key in RECEIVE_INPUT_KEYS:
                    win[key].update(disabled=False)
                if was_pending:
                    append_log('待ち受けを停止しました。')

    def _confirm_close_receive(self, win: eg.Window, append_log: Callable[[str], None]) -> bool:
        if not self.receive_pending:
            return True
        if eg.popup_yes_no('受信サーバーを停止して閉じますか？', title='受信モード') != 'Yes':
            return False
        append_log('停止しています…')
        self._request_receive_stop()
        deadline = time.monotonic() + 15
        while self.receive_pending and time.monotonic() < deadline:
            win.read(timeout=50)
            self._drain_receive_messages(win, append_log)
        if self.receive_pending:
            eg.popup_warning(
                '停止処理中です。しばらく待ってからもう一度閉じてください。', title='受信モード'
            )
            return False
        return True

    # ------------------------------------------------------------------ playback
    def _open_playback(self, recording: Recording) -> None:
        """ストリーム閲覧用の再生ページを開く。"""
        resource = recording.original_resource
        if resource is None:
            eg.popup_error('この番組にはストリーミングできるリソースがありません。', title='再生')
            return
        total_ms = parse_duration_ms(recording.duration) or parse_duration_ms(resource.duration)
        bitrate = resource.bitrate
        seekable = total_ms is not None and bitrate is not None

        self._play_cancel.clear()
        self._play_pause.clear()
        with self._play_lock:
            self._play_request = None
        self._play_player = None
        self._play_fullscreen = False
        self._play_position_ms = 0
        self._play_total_ms = total_ms
        self._play_bitrate = bitrate
        self._play_dragging = False
        while True:
            try:
                self.play_messages.get_nowait()
            except queue.Empty:
                break

        total_seconds = max(1, (total_ms or 0) // 1000)
        layout = [
            [
                eg.Frame(
                    '',
                    [
                        [
                            eg.Text(
                                'プレイヤーを埋め込んでいます…',
                                key='-P-VIDEO-MSG-',
                                background_color='black',
                                color='white',
                                font=('', 13),
                                text_align='center',
                                expand_x=True,
                                expand_y=True,
                            )
                        ]
                    ],
                    key='-P-VIDEO-',
                    relief='flat',
                    background_color='black',
                    expand_x=True,
                    expand_y=True,
                    size=(640, 320),
                )
            ],
            [
                eg.Slider(
                    (0, total_seconds),
                    default_value=0,
                    resolution=1,
                    key='-P-SEEK-',
                    enable_changed_events=True,
                    disable_number_display=True,
                    width=8,
                    expand_x=True,
                )
            ],
            [
                eg.Text(f'0:00:00 / {format_ms(total_ms) if total_ms else "--:--:--"}', key='-P-POS-'),
                eg.Push(),
                eg.Text('接続しています…', key='-P-STATUS-', expand_x=True),
            ],
            [
                eg.Button('一時停止', key='-P-PAUSE-', font=('', 9)),
                eg.Button('停止', key='-P-STOP-', font=('', 9)),
                eg.Button('全画面', key='-P-FS-', font=('', 9), disabled=True),
                eg.Push(),
                eg.Button('閉じる', key='-P-CLOSE-', font=('', 9)),
            ],
        ]
        win = eg.Window(
            f'再生 - {recording.title}',
            layout,
            size=(820, 360),
            resizable=True,
            row_padding=0,
            padding_y=2,
        )
        win.window.update_idletasks()
        self._play_video_hwnd = int(win['-P-VIDEO-'].widget.winfo_id())
        self._play_child_hwnd = None
        self._play_embedded = None
        self._play_window_fullscreen = False
        win['-P-VIDEO-'].widget.bind('<Configure>', self._on_play_video_resize)
        win.window.bind('<Escape>', lambda _event: self._exit_play_fullscreen(win))
        win['-P-SEEK-'].set_disabled(not seekable)
        win['-P-SEEK-'].widget.bind('<ButtonPress-1>', lambda _event: self._set_play_dragging(True))

        self._set_busy(True, f'再生中: {recording.title}')
        self._append_log(f'ストリーム再生: {recording.title}')
        self.worker.submit(self._playback_service(recording, resource, total_ms, bitrate))

        try:
            while win.is_alive():
                event, _values = win.read(timeout=100)
                self._drain_play_messages(win)
                if event in (eg.WINDOW_CLOSED, '-P-CLOSE-'):
                    break
                if event == '-P-PAUSE-':
                    if self._play_pause.is_set():
                        self._play_pause.clear()
                        win['-P-PAUSE-'].update(text='一時停止')
                        win['-P-STATUS-'].update(text='再生中')
                    else:
                        self._play_pause.set()
                        win['-P-PAUSE-'].update(text='再開')
                        win['-P-STATUS-'].update(text='一時停止中')
                elif event == '-P-STOP-':
                    win['-P-STATUS-'].update(text='停止しています…')
                    self._set_play_controls_stopped(win)
                    self._play_cancel.set()
                    self._terminate_play_player()
                elif event == '-P-FS-':
                    if self._play_embedded:
                        self._toggle_play_fullscreen(win)
                    else:
                        self._play_pause.clear()
                        win['-P-PAUSE-'].update(text='一時停止')
                        win['-P-FS-'].update(disabled=True)
                        win['-P-STATUS-'].update(text='全画面を切り替えています…')
                        self._request_play('fullscreen', not self._play_fullscreen)
                elif event == '-P-SEEK-' and seekable:
                    self._play_dragging = False
                    if self._play_pause.is_set():
                        self._play_pause.clear()
                        win['-P-PAUSE-'].update(text='一時停止')
                    target = int(float(win['-P-SEEK-'].get()) * 1000)
                    self._request_play('seek', target)
                    win['-P-STATUS-'].update(text=f'シークしています… {format_ms(target)}')
        finally:
            if self._play_window_fullscreen:
                try:
                    win.window.attributes('-fullscreen', False)
                except Exception:
                    pass
            self._play_video_hwnd = None
            self._play_child_hwnd = None
            self._play_embedded = None
            self._play_window_fullscreen = False
            self._play_pause.clear()
            self._play_cancel.set()
            self._terminate_play_player()
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                if self._drain_play_messages(win):
                    break
                time.sleep(0.05)
            win.close()
            self._set_busy(False, '再生を終了しました')

    def _set_play_controls_stopped(self, win: eg.Window) -> None:
        win['-P-PAUSE-'].update(disabled=True)
        win['-P-STOP-'].update(disabled=True)
        win['-P-SEEK-'].set_disabled(True)
        if self._play_embedded:
            win['-P-FS-'].update(
                text='全画面解除' if self._play_window_fullscreen else '全画面',
                disabled=False,
            )
        else:
            win['-P-FS-'].update(disabled=True)

    def _on_play_video_resize(self, _event: Any = None) -> None:
        if self._play_child_hwnd is not None and self._play_video_hwnd is not None:
            _win_resize_embedded(self._play_child_hwnd, self._play_video_hwnd)

    def _toggle_play_fullscreen(self, win: eg.Window) -> None:
        self._play_window_fullscreen = not self._play_window_fullscreen
        try:
            win.window.attributes('-fullscreen', self._play_window_fullscreen)
        except Exception:
            pass
        win['-P-FS-'].update(text='全画面解除' if self._play_window_fullscreen else '全画面')
        win.window.update_idletasks()
        self._on_play_video_resize()

    def _exit_play_fullscreen(self, win: eg.Window) -> None:
        if self._play_window_fullscreen:
            self._toggle_play_fullscreen(win)

    def _set_play_dragging(self, dragging: bool) -> None:
        self._play_dragging = dragging

    def _terminate_play_player(self) -> None:
        player = self._play_player
        if player is not None:
            try:
                player.terminate()
            except Exception:
                pass
            try:
                if player.stdin is not None:
                    player.stdin.close()
            except Exception:
                pass

    def _update_play_position(self, win: eg.Window, position_ms: int) -> None:
        total = self._play_total_ms
        label = format_ms(position_ms)
        if total is not None:
            label += f' / {format_ms(total)}'
        win['-P-POS-'].update(text=label)
        if total is not None and not self._play_dragging:
            win['-P-SEEK-'].set(max(0, min(position_ms, total)) / 1000)

    def _drain_play_messages(self, win: eg.Window) -> bool:
        ended = False
        while True:
            try:
                message = self.play_messages.get_nowait()
            except queue.Empty:
                return ended
            kind = message[0]
            if kind == 'status':
                win['-P-STATUS-'].update(text=message[1])
            elif kind == 'position':
                self._update_play_position(win, int(message[1]))
            elif kind == 'started':
                fullscreen = bool(message[1])
                self._play_fullscreen = fullscreen
                if self._play_embedded is not True:
                    win['-P-FS-'].update(text='全画面解除' if fullscreen else '全画面')
            elif kind == 'embedded':
                embedded = bool(message[1])
                generation = int(message[2]) if len(message) > 2 else self._play_generation
                if generation != self._play_generation:
                    continue
                self._play_embedded = embedded
                win['-P-FS-'].update(
                    text='全画面解除' if self._play_window_fullscreen else '全画面',
                    disabled=False,
                )
                if embedded:
                    win['-P-VIDEO-MSG-'].update(text='')
                    win['-P-STATUS-'].update(text='埋め込み再生中')
                else:
                    win['-P-VIDEO-MSG-'].update(text='映像は外部プレイヤーで表示されています')
                    win['-P-STATUS-'].update(text='外部プレイヤーで再生中（全画面は再起動）')
            elif kind == 'ended':
                _, success, text = message
                ended = True
                self._play_child_hwnd = None
                win['-P-STATUS-'].update(text=text)
                self._set_play_controls_stopped(win)
                win['-P-VIDEO-MSG-'].update(text=text)
                self._append_log(('✅ ' if success else '⚠️ ') + text)
                if not success and not self.closing:
                    eg.popup_error(text, title='再生エラー')

    def _persist_config(self) -> bool:
        """現在の URL・保存先と設定を pydtcpip_gui.toml に書き出す。"""
        try:
            location = self.window['-LOCATION-'].get().strip()
            output = self.window['-OUTPUT-'].get().strip()
        except Exception:
            location = ''
            output = ''
        if location:
            self.config.location = location
        if output:
            self.config.output = output
        self.config.credentials_file = self.credentials_file
        self.config.data_dir = self.data_dir
        try:
            save_config(self.config, self.config_path)
        except OSError as ex:
            self._append_log(f'⚠️ 設定ファイルを保存できません: {ex}')
            return False
        return True

    def _on_connect(self) -> None:
        if self.busy:
            return
        location = self.window['-LOCATION-'].get().strip()
        if location == '':
            eg.popup_error('デバイス説明 URL を入力してください。', title='接続')
            return
        self.config.location = location
        self._persist_config()
        self.entries = []
        self.path = [('0', 'ルート')]
        self.window['-RECORDINGS-'].update(values=[])
        self.window['-COUNT-'].update(text='0 件')
        self.window['-PATH-'].update(text='ルート')
        self._set_busy(True, '接続しています…')
        self._append_log(f'接続: {location}')
        self.worker.submit(self._connect(location))

    def _on_connected(
        self, info: str | None, entries: list[Container | Recording] | None, error: str | None
    ) -> None:
        if error is not None:
            self._set_busy(False, '中止しました' if error == '中止しました' else '接続に失敗しました')
            self._append_log(f'❌ {error}')
            if not self.closing and error != '中止しました':
                eg.popup_error(error, title='接続エラー')
            return
        assert info is not None and entries is not None
        self._show_entries(entries)
        self._set_busy(False, f'{info} に接続しました')
        self.window.set_title(f'pydtcpip - {info}')
        self._append_log(f'{info} に接続しました。')

    def _on_open(self) -> None:
        if self.busy:
            return
        entry = self._selected_entry()
        if isinstance(entry, Container):
            base_path = list(self.path)
            self.path.append((entry.id, entry.title))
            self._start_browse(entry.id, f'「{entry.title}」を読み込んでいます…', base_path)

    def _on_up(self) -> None:
        if self.busy or len(self.path) <= 1:
            return
        base_path = list(self.path)
        self.path.pop()
        self.window['-PATH-'].update(text=' / '.join(title for _, title in self.path))
        self._start_browse(self.path[-1][0], '読み込んでいます…', base_path)

    def _start_browse(
        self, object_id: str, status: str, base_path: list[tuple[str, str]]
    ) -> None:
        self._browse_base_path = base_path
        self.cancel_event.clear()
        self.window['-PROGRESS-'].update(value=0)
        self._set_busy(True, status, cancellable=True)
        self._append_log(status)
        self.worker.submit(self._browse_folder(object_id))

    def _on_browsed(self, entries: list[Container | Recording] | None, error: str | None) -> None:
        if error is not None:
            # 失敗したフォルダに入ったままにせず、元の階層に戻す
            self.path = list(self._browse_base_path)
            self.window['-PATH-'].update(text=' / '.join(title for _, title in self.path))
            self._set_busy(False, '中止しました' if error == '中止しました' else '一覧を取得できませんでした')
            self._append_log(f'❌ {error}')
            if not self.closing and error != '中止しました':
                eg.popup_error(error, title='一覧の取得')
            return
        assert entries is not None
        self._show_entries(entries)
        self._set_busy(False, f'{len(entries)} 件')

    def _on_browse(self) -> None:
        current = Path(self.window['-OUTPUT-'].get().strip() or DEFAULT_OUTPUT)
        initial = current.parent if current.parent.is_dir() else self.output_dir
        selected = eg.popup_get_file(
            '保存先を選択',
            title='保存先',
            initial_folder=str(initial),
            save_as=True,
            default_extension='.m2ts',
            file_types=[('MPEG-TS', '*.m2ts'), ('すべてのファイル', '*.*')],
        )
        if selected:
            path = Path(selected)
            self.output_dir = path.parent
            self.window['-OUTPUT-'].update(text=str(path))

    def _on_start(self) -> None:
        if self.busy:
            return
        entry = self._selected_entry()
        if not isinstance(entry, Recording):
            eg.popup_warning('番組を選択してください。', title='再生' if self.mode == 'stream' else 'Move')
            return
        if self.mode == 'stream':
            self._persist_config()
            self._open_playback(entry)
            return
        text = self.window['-OUTPUT-'].get().strip()
        if text == '':
            eg.popup_warning('保存先を指定してください。', title='Move')
            return
        output = Path(text).expanduser()
        if not output.parent.is_dir():
            eg.popup_error(f'保存先のフォルダがありません:\n{output.parent}', title='Move')
            return
        self.output_dir = output.parent
        self.config.output = str(output)
        self._persist_config()

        resume_path = resume_path_for(output)
        pending_path = output.with_name(f'.{output.name}.part')
        if resume_path.exists():
            if not pending_path.exists():
                eg.popup_error(
                    f'再開用の情報はありますが、受信データがありません:\n{pending_path}',
                    title='再開',
                )
                return
            if eg.popup_yes_no('前回の Move が未完了です。同じ転送を再開しますか？', title='再開') != 'Yes':
                return
            try:
                state = MoveResumeState.model_validate_json(resume_path.read_text(encoding='utf-8'))
            except Exception as ex:
                eg.popup_error(f'再開情報を読み込めません:\n{ex}', title='再開')
                return
            self._start_job(self._resume_move(state, output), 'Move を再開しています…')
            return

        if pending_path.exists():
            eg.popup_error(
                f'未完了の受信データが残っています:\n{pending_path}\n'
                '再開情報がないため、このファイルを削除してから実行してください。',
                title='Move',
            )
            return
        if output.exists():
            eg.popup_error(f'保存先に既にファイルがあります:\n{output}', title='Move')
            return

        self._start_job(self._receive_move(entry, output), 'Move を開始しています…')

    def _start_job(self, coroutine: Coroutine[Any, Any, None], status: str) -> None:
        self.cancel_event.clear()
        self.window['-PROGRESS-'].update(value=0)
        self._set_busy(True, status, cancellable=True)
        self._append_log(status)
        self.worker.submit(coroutine)

    def _on_cancel(self) -> None:
        if not self.busy:
            return
        self.cancel_event.set()
        self.window['-CANCEL-'].update(disabled=True)
        self.window['-STATUS-'].update(text='中止しています…')
        self._append_log('中断を要求しました。')

    def _on_transfer_finished(self, success: bool, status: str, detail: str) -> None:
        if success:
            self.window['-PROGRESS-'].update(value=100)
        self._set_busy(False, status)
        self._append_log(('✅ ' if success else '⚠️ ') + detail)
        if self.closing:
            return
        if success:
            eg.popup_info(detail, title='完了')
        elif status != '中止しました':
            eg.popup_error(detail, title='エラー')

    def _on_list_double_click(self, event: Any) -> None:
        listbox = self.window['-RECORDINGS-'].widget
        index = listbox.nearest(event.y)
        if 0 <= index < len(self.entries):
            listbox.selection_clear(0, 'end')
            listbox.selection_set(index)
            self._update_action_buttons()
            self._on_open()

    # -------------------------------------------------------------- coroutines
    async def _discover(self) -> None:
        try:
            async with DLNAClient() as dlna:
                servers = await dlna.discover(timeout=3.0, port=SEARCH_PORT)
        except Exception as ex:
            self._emit('devices', None, str(ex))
        else:
            self._emit('devices', servers, None)

    async def _close_session(self) -> None:
        session = self.session
        self.session = None
        if session is not None:
            try:
                await session.dlna.close()
            except Exception:
                pass

    async def _connect(self, location: str) -> None:
        await self._close_session()
        dlna: DLNAClient | None = None
        try:
            dlna = DLNAClient(timeout=HTTP_TIMEOUT)
            server = await dlna.get_server(location)
            self.session = DeviceSession(dlna, server)
            info = f'{server.description.friendly_name} ({server.description.model_name})'
            self._emit('log', f'デバイス: {info}')
            entries = await self._browse_all(server, '0')
        except Cancelled:
            await self._close_session()
            if dlna is not None:
                await dlna.close()
            self._emit('connect', None, None, '中止しました')
        except Exception as ex:
            await self._close_session()
            if dlna is not None:
                await dlna.close()
            self._emit('connect', None, None, str(ex))
        else:
            self._emit('connect', info, entries, None)

    async def _browse_folder(self, object_id: str) -> None:
        session = self.session
        if session is None:
            self._emit('browse', None, '接続されていません。もう一度接続してください。')
            return
        try:
            entries = await self._browse_all(session.server, object_id)
        except Cancelled:
            self._emit('browse', None, '中止しました')
        except Exception as ex:
            self._emit('browse', None, str(ex))
        else:
            self._emit('browse', entries, None)

    async def _browse_all(self, server: MediaServer, object_id: str) -> list[Container | Recording]:
        """ページ単位で一覧を取得し、一時的な失敗は再試行する。"""
        entries: list[Container | Recording] = []
        while True:
            result = await self._browse_page(server, object_id, start=len(entries))
            entries.extend(result.objects)
            self._emit('count', len(entries), result.total_matches)
            if result.number_returned == 0 or len(entries) >= result.total_matches:
                break
            if self.cancel_event.is_set():
                raise Cancelled
        return entries

    async def _browse_page(self, server: MediaServer, object_id: str, *, start: int):
        for attempt in range(BROWSE_RETRIES + 1):
            if self.cancel_event.is_set():
                raise Cancelled
            try:
                return await server.browse(object_id, start=start, count=BROWSE_PAGE_SIZE)
            except DLNAError as ex:
                # 通信タイムアウトなどの一時的な失敗だけ再試行する（UPnP エラーは再試行しない）
                if attempt >= BROWSE_RETRIES or ex.http_status is not None:
                    raise
                self._emit('log', f'一覧の取得を再試行します ({ex})')
                await asyncio.sleep(0.5 * (attempt + 1))

    def _make_callbacks(
        self,
        resume_path: Path | None,
        *,
        emit: Callable[..., None] | None = None,
        cancellable: bool = True,
    ) -> tuple[Callable[[Any], None], Callable[[MoveResumeState | None], None]]:
        """転送イベントから進捗とログを作り、再開情報を保存するコールバックを返す。"""
        send = emit or self._emit
        total: int | None = None
        use_content = False
        last_percent = -1
        last_report = 0.0

        def save_resume_state(state: MoveResumeState | None) -> None:
            if resume_path is None:
                return
            if state is None:
                resume_path.unlink(missing_ok=True)
                return
            with resume_path.open('wb') as file:
                resume_path.chmod(0o600)
                file.write(state.model_dump_json().encode('utf-8'))

        def on_event(event: Any) -> None:
            nonlocal total, use_content, last_percent, last_report
            if cancellable and self.cancel_event.is_set() and event.type in CANCELLABLE_EVENTS:
                raise Cancelled
            if isinstance(event, AuthenticationStarted):
                send('status', '認証しています…')
            elif isinstance(event, AuthenticationCompleted):
                send('log', '認証が完了しました。')
            elif isinstance(event, TransferStarted):
                if event.total_http_bytes is not None:
                    total, use_content = event.total_http_bytes, False
                elif event.total_content_bytes is not None:
                    total, use_content = event.total_content_bytes, True
                else:
                    total, use_content = None, False
                send('status', '転送しています…')
                if total:
                    send('log', f'転送を開始しました ({total / 1024 / 1024:.1f} MB)。')
            elif isinstance(event, TransferProtectionObserved):
                mode = event.encryption_mode.value
                send('log', f'コピー制御: 0x{mode:x}' if mode is not None else 'コピー制御: 不明')
            elif isinstance(event, TransferProgressed):
                completed = event.content_bytes if use_content else event.http_bytes
                megabytes = completed / 1024 / 1024
                if total is None:
                    now = time.monotonic()
                    if now - last_report >= 0.5:
                        last_report = now
                        send('status', f'転送しています… {megabytes:.1f} MB')
                    return
                percent = min(100, int(completed * 100 / total))
                if percent != last_percent:
                    last_percent = percent
                    send('progress', percent)
                    send(
                        'status',
                        f'転送しています… {percent}% ({megabytes:.1f} / {total / 1024 / 1024:.1f} MB)',
                    )
            elif isinstance(event, TransferReceived):
                send('progress', 100)
                send('status', '受信完了。ファイルを保存しています…')
                send('log', 'すべてのデータを受信しました。')
            elif isinstance(event, SinkPersisted):
                send('status', 'Move を確定しています…')
                send('log', 'ファイルを保存しました。Move を確定しています…')
            elif isinstance(event, MoveFinalized):
                send('log', 'Move を確定しました。')
            elif isinstance(event, MoveCompleted):
                send('log', 'Move が完了しました。')
            elif isinstance(event, MoveCancelled):
                send('log', 'Move を取り消しました。')
            elif isinstance(event, MoveResumeRequired):
                send('log', '⚠️ 確定応答がありません。再開用のデータを保持しています。')
            elif isinstance(event, MoveFinalizeRejected):
                send('log', '⚠️ Move の確定が拒否されました。')

        return on_event, save_resume_state

    @staticmethod
    def _start_player(command: str) -> subprocess.Popen[bytes]:
        if not command.strip():
            raise ValueError('プレイヤーコマンドが設定されていません。')
        args = split_player_command(command)
        if not args:
            raise ValueError('プレイヤーコマンドが空です。')
        kwargs: dict[str, Any] = {}
        if os.name == 'nt':
            kwargs['creationflags'] = subprocess.CREATE_NO_WINDOW
        return subprocess.Popen(
            args,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            **kwargs,
        )

    @staticmethod
    def _finish_player(player: subprocess.Popen[bytes] | None, *, terminate: bool) -> None:
        if player is None:
            return
        if terminate:
            try:
                player.terminate()
            except Exception:
                pass
        try:
            if player.stdin is not None:
                player.stdin.close()
        except Exception:
            pass
        if terminate:
            try:
                player.wait(timeout=2)
            except Exception:
                try:
                    player.kill()
                except Exception:
                    pass
        else:
            # 再生終了後もバッファを再生し続けるため、終了待ちだけ別スレッドで行う
            threading.Thread(target=player.wait, daemon=True).start()

    async def _embed_player(self, pid: int, generation: int) -> None:
        """プレイヤーのウィンドウを再生ページに埋め込む。"""
        parent = self._play_video_hwnd
        if parent is None or os.name != 'nt':
            self._emit_play('embedded', False, generation)
            return
        window = await asyncio.to_thread(_win_find_player_window, pid, 10.0)
        embedded = False
        if window is not None:
            embedded = await asyncio.to_thread(_win_embed_window, window, parent)
            if embedded:
                self._play_child_hwnd = window
        self._emit_play('embedded', embedded, generation)

    async def _playback_service(
        self,
        recording: Recording,
        resource: Any,
        total_ms: int | None,
        bitrate: int | None,
    ) -> None:
        """区間ごとにストリームを受信し、シーク・全画面切替で再接続する。"""
        try:
            store, creds = self._open_store()
        except Exception as ex:
            self._emit_play('ended', False, f'認証情報を読み込めません: {ex}')
            return
        start_ms = 0
        fullscreen = False
        async with DTCPClient(creds, srm=store.load_srm(), on_srm_update=store.save_srm) as client:
            while True:
                command = self.config.player_fullscreen if fullscreen else self.config.player
                try:
                    player = self._start_player(command)
                except Exception as ex:
                    self._emit_play(
                        'ended',
                        False,
                        f'プレイヤーを起動できません。設定のプレイヤーコマンドを確認してください: {ex}',
                    )
                    return
                self._play_player = player
                self._play_child_hwnd = None
                self._play_generation += 1
                generation = self._play_generation
                embed_started = False
                stdin = player.stdin
                if stdin is None:
                    self._emit_play('ended', False, 'プレイヤーの標準入力を作成できませんでした。')
                    return

                def write_chunk(chunk: bytes, stdin: Any = stdin) -> None:
                    stdin.write(chunk)
                    stdin.flush()

                async def on_data(chunk: bytes) -> None:
                    nonlocal embed_started
                    if not embed_started:
                        # 映像データが届いてからプレイヤーのウィンドウを探す
                        embed_started = True
                        asyncio.create_task(self._embed_player(player.pid, generation))
                    while self._play_pause.is_set():
                        if self._play_cancel.is_set():
                            raise Cancelled
                        await asyncio.sleep(0.05)
                    if self._play_cancel.is_set():
                        raise Cancelled
                    try:
                        await asyncio.to_thread(write_chunk, chunk)
                    except (BrokenPipeError, OSError) as ex:
                        raise PlayerClosed from ex

                def make_on_event(segment_start: int) -> Callable[[Any], None]:
                    last_emit = 0.0

                    def on_event(event: Any) -> None:
                        nonlocal last_emit
                        if isinstance(event, AuthenticationStarted):
                            self._emit_play('status', '認証しています…')
                        elif isinstance(event, TransferProtectionObserved):
                            mode = event.encryption_mode.value
                            self._emit_play(
                                'status',
                                f'再生中 (コピー制御 0x{mode:x})' if mode is not None else '再生中',
                            )
                        elif isinstance(event, TransferProgressed):
                            if bitrate:
                                position = segment_start + int(event.content_bytes * 1000 / bitrate)
                                if total_ms is not None:
                                    position = min(position, total_ms)
                                self._play_position_ms = position
                                now = time.monotonic()
                                if now - last_emit >= 0.5:
                                    last_emit = now
                                    self._emit_play('position', position)

                    return on_event

                time_range = TimeRange(start_ms=start_ms) if start_ms > 0 else None
                task = asyncio.create_task(
                    client.stream(
                        resource,
                        on_data,
                        time_range=time_range,
                        on_event=make_on_event(start_ms),
                    )
                )
                self._play_position_ms = start_ms
                self._emit_play('position', start_ms)
                self._emit_play('started', fullscreen)
                self._emit_play('status', '接続しています…')

                request: tuple[str, Any] | None = None
                completed = False
                player_closed = False
                error_text: str | None = None
                try:
                    while not task.done():
                        if self._play_cancel.is_set():
                            task.cancel()
                            break
                        request = self._take_play_request()
                        if request is not None:
                            task.cancel()
                            break
                        await asyncio.sleep(0.1)
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                    except PlayerClosed:
                        player_closed = True
                    except Exception as ex:
                        error_text = str(ex)
                    else:
                        completed = True
                finally:
                    terminate = self._play_cancel.is_set() or request is not None or not completed
                    await asyncio.to_thread(self._finish_player, player, terminate=terminate)
                    self._play_player = None

                if completed:
                    self._emit_play('ended', True, '再生が終了しました。')
                    return
                if player_closed and not self._play_cancel.is_set() and request is None:
                    self._emit_play('ended', True, 'プレイヤーが終了したため再生を停止しました。')
                    return
                if error_text is not None:
                    self._emit_play('ended', False, f'再生に失敗しました: {error_text}')
                    return
                if self._play_cancel.is_set() or request is None:
                    self._emit_play('ended', True, '再生を停止しました。')
                    return
                if request[0] == 'seek':
                    start_ms = max(0, int(request[1]))
                    self._emit_play('status', f'シークしています… {format_ms(start_ms)}')
                elif request[0] == 'fullscreen':
                    fullscreen = bool(request[1])
                    start_ms = self._play_position_ms
                    self._emit_play('status', '全画面を切り替えています…')

    async def _receive_service(self, settings: ReceiveSettings) -> None:
        stop_event = asyncio.Event()
        self._receiver_stop_event = stop_event
        receiver: DubbingReceiver | None = None
        try:
            credentials = self._load_receive_credentials()
            if credentials is None:
                return
            store, creds = credentials
            settings.directory.mkdir(parents=True, exist_ok=True)

            def create_sink(recording: Recording) -> FileSink:
                output = receive_output_path(settings.directory, recording)
                sink = FileSink(output)
                if output.exists() or sink.pending_path.exists():
                    raise FileExistsError(f'受信先に既にファイルがあります: {output}')
                self._receive_outputs[recording.id] = output
                self._emit_receive('log', f'受信: {recording.title} -> {output.name}')
                self._emit_receive('status', f'受信中: {recording.title}')
                return sink

            def on_resume_state(recording: Recording, state: MoveResumeState | None) -> None:
                output = self._receive_outputs.get(recording.id)
                if output is None:
                    return
                path = resume_path_for(output)
                if state is None:
                    path.unlink(missing_ok=True)
                    return
                with path.open('wb') as file:
                    path.chmod(0o600)
                    file.write(state.model_dump_json().encode('utf-8'))

            on_event, _ = self._make_callbacks(None, emit=self._emit_receive, cancellable=False)
            receiver = DubbingReceiver(
                creds,
                create_sink,
                interface=settings.interface,
                allowed_sources=frozenset(settings.sources) if settings.sources else None,
                port=settings.port,
                name=settings.name,
                srm=store.load_srm(),
                on_srm_update=store.save_srm,
                on_resume_state=on_resume_state,
                on_event=on_event,
            )
            await receiver.start()
            if self._receiver_stop_requested:
                stop_event.set()
            self._emit_receive('listening', f'{settings.name} ({receiver.base_url})')
            await stop_event.wait()
        except Exception as ex:
            self._emit_receive('error', str(ex))
        finally:
            if receiver is not None:
                try:
                    await receiver.stop()
                except Exception as ex:
                    self._emit_receive('log', f'停止時のエラー: {ex}')
            self._receiver_stop_event = None
            self._receiver_stop_requested = False
            self._emit_receive('stopped', '')

    async def _receive_move(self, recording: Recording, output: Path) -> None:
        resume_path = resume_path_for(output)
        on_event, save_resume_state = self._make_callbacks(resume_path)
        credentials = self._load_credentials(resume_path)
        if credentials is None:
            return
        store, creds = credentials
        try:
            async with DTCPClient(creds, srm=store.load_srm(), on_srm_update=store.save_srm) as client:
                self._emit('log', f'Move を開始: {recording.title}')
                written = await client.move(
                    self._require_move_resource(recording),
                    FileSink(output),
                    on_resume_state=save_resume_state,
                    on_event=on_event,
                )
        except Cancelled:
            self._emit('transfer', False, '中止しました', 'Move を中止しました。受信途中のデータは削除されています。')
        except Exception as ex:
            hint = '（再開用のデータを保持しています）' if resume_path.exists() else ''
            self._emit('transfer', False, '失敗しました', f'{ex}{hint}')
        else:
            self._emit('transfer', True, '完了', f'{written / 1024 / 1024:.1f} MB を保存しました:\n{output}')

    async def _resume_move(self, state: MoveResumeState, output: Path) -> None:
        resume_path = resume_path_for(output)
        on_event, save_resume_state = self._make_callbacks(resume_path)
        credentials = self._load_credentials(resume_path)
        if credentials is None:
            return
        store, creds = credentials
        try:
            async with DTCPClient(creds, srm=store.load_srm(), on_srm_update=store.save_srm) as client:
                written = await client.resume_move(
                    state,
                    FileSink.resume(output),
                    on_resume_state=save_resume_state,
                    on_event=on_event,
                )
        except Cancelled:
            self._emit('transfer', False, '中止しました', '再開処理を中止しました。')
        except Exception as ex:
            hint = '（再開用のデータを保持しています）' if resume_path.exists() else ''
            self._emit('transfer', False, '失敗しました', f'{ex}{hint}')
        else:
            self._emit('transfer', True, '完了', f'{written / 1024 / 1024:.1f} MB を保存しました:\n{output}')

    @staticmethod
    def _require_move_resource(recording: Recording):
        resource = recording.original_move_resource
        if resource is None:
            raise ValueError('この番組には Move できるオリジナル画質のリソースがありません。')
        return resource

    def _open_store(self) -> tuple[DeviceStore, DeviceCredentials]:
        data_dir = Path(self.data_dir).expanduser() if self.data_dir else None
        store = DeviceStore(data_dir)
        credentials_path = Path(self.credentials_file).expanduser() if self.credentials_file else None
        return store, store.load_credentials(credentials_path)

    def _load_credentials(self, resume_path: Path | None) -> tuple[DeviceStore, DeviceCredentials] | None:
        try:
            return self._open_store()
        except Exception as ex:
            hint = '（再開用のデータを保持しています）' if resume_path is not None and resume_path.exists() else ''
            self._emit('transfer', False, '失敗しました', f'認証情報を読み込めません: {ex}{hint}')
            return None

    def _load_receive_credentials(self) -> tuple[DeviceStore, DeviceCredentials] | None:
        try:
            return self._open_store()
        except Exception as ex:
            self._emit_receive('error', f'認証情報を読み込めません: {ex}')
            return None

    # --------------------------------------------------------------------- loop
    def _wait_for_idle(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while self.busy and time.monotonic() < deadline:
            self._drain_messages()
            self.window.refresh()
            time.sleep(0.05)

    def run(self) -> None:
        try:
            while self.window.is_alive():
                event, _values = self.window.read(timeout=100)
                self._drain_messages()
                if event == eg.WINDOW_CLOSED:
                    if self.busy:
                        if eg.popup_yes_no('処理中です。中止して終了しますか？', title='終了') != 'Yes':
                            continue
                        self.closing = True
                        self.cancel_event.set()
                        self._wait_for_idle(5.0)
                    break
                if event in ('-MODE-MOVE-', '-MODE-STREAM-'):
                    self._on_mode_change()
                elif event == '-RECEIVE-MODE-':
                    self._on_receive_mode()
                elif event == '-DISCOVER-':
                    self._on_discover()
                elif event == '-CONNECT-':
                    self._on_connect()
                elif event == '-RECORDINGS-':
                    self._update_action_buttons()
                elif event == '-OPEN-':
                    self._on_open()
                elif event == '-UP-':
                    self._on_up()
                elif event == '-BROWSE-':
                    self._on_browse()
                elif event == '-START-':
                    self._on_start()
                elif event == '-SETTINGS-':
                    self._on_settings()
                elif event == '-CANCEL-':
                    self._on_cancel()
        finally:
            self._request_receive_stop()
            self._play_cancel.set()
            self._terminate_play_player()
            self._persist_config()
            try:
                self.worker.submit(self._close_session()).result(timeout=2.0)
            except Exception:
                pass
            self.worker.stop()
            self.window.close()


def main() -> None:
    App().run()


if __name__ == '__main__':
    main()

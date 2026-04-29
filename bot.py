import asyncio
import logging
import os
import re
import shutil
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, time as dt_time, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import List, Literal, Optional, Tuple, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import discord
from anthropic import Anthropic, AnthropicError, BadRequestError, APIStatusError
from discord.opus import Decoder as OpusDecoder
from discord.ext import tasks
from dotenv import load_dotenv

try:
    from discord.ext import voice_recv
except Exception:  # optional; required only when CALLS_ENABLED=true
    voice_recv = None  # type: ignore[assignment]

try:
    from openai import BadRequestError as OpenAIBadRequestError
    from openai import OpenAI
except Exception:  # optional; required only when STT_PROVIDER=openai
    OpenAI = None  # type: ignore[assignment]
    OpenAIBadRequestError = None  # type: ignore[assignment,misc]


load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
# Шум от discord-ext-voice_recv: лишние поля WS (seq), обычные RTCP Sender Report как «unexpected».
logging.getLogger("discord.ext.voice_recv").setLevel(logging.WARNING)
logger = logging.getLogger("daily-summary-bot")

_PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"
KV_PROMPT_TEAM = "discord_bot.team_context"
KV_PROMPT_DAILY = "discord_bot.daily_summary"
KV_PROMPT_CALL = "discord_bot.call_summary"

_prompt_team_context: str = ""
_prompt_daily_template: str = ""
_prompt_call_template: str = ""

# Жёсткий fallback только для team_context (как бывший DEFAULT_COMPANY_CONTEXT), если нет БД и нет файла.
_HARDCODE_TEAM_CONTEXT = """
Компания: Hyperschool — пул (стейкинг/бэкинг) для покерных игроков.
Масштаб: 1000+ игроков, несколько покер-румов (PokerStars, Betclic, GGpoker, iPoker, ACR, Unibet, Winamax).

Бизнес-процесс: игроки ежемесячно делят профит пропорционально ожиданию (EV). Ожидание считается по EV-формулам — это ключевой расчётный процесс компании. Любые изменения в формулах, коэффициентах, методике расчёта — высокоприоритетная тема.

Отделы и роли:
- Разработка — автоматизация расчётов, внутренние инструменты, интеграции с румами.
- Клиентский отдел — коммуникация с игроками, онбординг, решение проблем с выплатами и аккаунтами.
- CEO: 9s8s6h.
- shvedkin: координация разработки, дизайн, редактура.
- tashle: финансы, дизайн.

Доменные термины (не переводить, не раскрывать аббревиатуры):
EV, чип-EV, ROI, винрейт, банкролл, стейкинг, бэкинг, эквити, дисперсия, волатильность, даунстрик, апстрик, лимит, хайролл, MTT, кэш, ран, аффилейт, перебор, недобор.

Приоритеты для саммари (выделяй в первую очередь):
- Финансы: изменения формул, расчёты, выплаты, проблемы с румами.
- Блокеры: что мешает команде или клиентам.
- Решения: что зафиксировано как договорённость (на созвоне или в тексте).
- Дедлайны и сроки.
""".strip()


def _fetch_key_value_prompts_from_mssql(
    keys: tuple[str, ...],
    *,
    log_connection: bool = True,
    log_error_exception: bool = True,
) -> tuple[dict[str, str], Literal["skip", "ok", "error"]]:
    """
    Читает value из ai_configs по списку key.
    Переменные окружения (все опциональны; если не заданы — БД не используется):
    DISCORD_BOT_PROMPTS_DB_HOST, DISCORD_BOT_PROMPTS_DB_NAME,
    DISCORD_BOT_PROMPTS_DB_USER, DISCORD_BOT_PROMPTS_DB_PASSWORD,
    DISCORD_BOT_PROMPTS_DB_PORT (по умолчанию 1433).
    Опционально для «TCP ок, pymssql нет»: DISCORD_BOT_PROMPTS_DB_TDS_VERSION (например 7.4),
    DISCORD_BOT_PROMPTS_DB_ENCRYPTION = off | request | require.

    Второй элемент кортежа: skip (БД не настроена / нет pymssql), ok (запрос выполнен), error (сбой).
    """
    host = os.getenv("DISCORD_BOT_PROMPTS_DB_HOST", "").strip()
    database = os.getenv("DISCORD_BOT_PROMPTS_DB_NAME", "").strip()
    user = os.getenv("DISCORD_BOT_PROMPTS_DB_USER", "").strip()
    password = os.getenv("DISCORD_BOT_PROMPTS_DB_PASSWORD", "").strip()
    port = os.getenv("DISCORD_BOT_PROMPTS_DB_PORT", "").strip() or "1433"
    if not (host and database and user and password):
        return {}, "skip"
    try:
        import pymssql
    except ImportError:
        if log_connection:
            logger.warning("pymssql не установлен — промпты только из файлов.")
        return {}, "skip"

    # ADO.NET: "tcp:host,1433". pymssql надёжнее с отдельными server= и port= (не одна строка "host,1433").
    host_part = host.strip()
    if host_part.lower().startswith("tcp:"):
        host_part = host_part[4:].strip()
    try:
        default_port = int(str(port).strip())
    except ValueError:
        default_port = 1433
    srv_host = host_part
    srv_port = default_port
    if "," in host_part:
        h2, p2 = host_part.rsplit(",", 1)
        srv_host = h2.strip()
        try:
            srv_port = int(p2.strip())
        except ValueError:
            srv_port = default_port
    out: dict[str, str] = {}
    connect_kw: dict = {
        "server": srv_host,
        "port": srv_port,
        "user": user,
        "password": password,
        "database": database,
        "timeout": 15,
        "login_timeout": 15,
    }
    tds_ver = os.getenv("DISCORD_BOT_PROMPTS_DB_TDS_VERSION", "").strip()
    if tds_ver:
        connect_kw["tds_version"] = tds_ver
    enc_raw = os.getenv("DISCORD_BOT_PROMPTS_DB_ENCRYPTION", "").strip().lower()
    if enc_raw in ("off", "request", "require"):
        connect_kw["encryption"] = enc_raw
    try:
        if log_connection:
            logger.info(
                "MS SQL (промпты): server=%s port=%s database=%s user=%s tds_version=%s encryption=%s",
                srv_host,
                srv_port,
                database,
                user,
                connect_kw.get("tds_version", "(default)"),
                connect_kw.get("encryption", "(default)"),
            )
        conn = pymssql.connect(**connect_kw)
        try:
            ph = ",".join(["%s"] * len(keys))
            sql = f"SELECT [key], [value] FROM ai_configs WHERE [key] IN ({ph})"
            with conn.cursor() as cur:
                cur.execute(sql, keys)
                for row in cur.fetchall() or []:
                    if not row or len(row) < 2:
                        continue
                    k = str(row[0]).strip() if row[0] is not None else ""
                    v = row[1]
                    if k and v is not None:
                        s = str(v).strip()
                        if s:
                            out[k] = s
        finally:
            conn.close()
    except Exception as exc:
        if log_error_exception:
            logger.exception("Не удалось загрузить промпты из MS SQL (fallback на файлы).")
        else:
            logger.warning(
                "Не удалось обновить промпты из MS SQL, оставлены предыдущие значения: %s",
                exc,
            )
        return {}, "error"
    return out, "ok"


def _read_prompt_file(filename: str) -> str:
    path = _PROMPTS_DIR / filename
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        raise ValueError(f"Пустой файл промпта: {path}")
    return text


def _pick_prompt(
    kv_key: str,
    filename: str,
    db_map: dict[str, str],
    *,
    hardcoded_fallback: Optional[str],
    log_loads: bool = True,
) -> str:
    """Порядок: БД → локальный .txt → опциональный встроенный fallback (только team_context)."""
    v = (db_map.get(kv_key) or "").strip()
    if v:
        if log_loads:
            logger.info("Промпт загружен из БД: %s", kv_key)
        return v
    try:
        t = _read_prompt_file(filename)
        if log_loads:
            logger.info("Промпт загружен из файла: %s", filename)
        return t
    except OSError as exc:
        if log_loads:
            logger.warning("Файл промпта недоступен (%s): %s", filename, exc)
    if hardcoded_fallback is not None and hardcoded_fallback.strip():
        if log_loads:
            logger.warning("Промпт %s: используется встроенный fallback", kv_key)
        return hardcoded_fallback.strip()
    raise RuntimeError(
        f"Промпт «{kv_key}» не загружен: нет значения в БД и не прочитан prompts/{filename}."
    )


def _apply_dsb_placeholders(template: str, mapping: dict[str, str]) -> str:
    out = template
    for token, repl in mapping.items():
        out = out.replace(token, repl)
    return out


def _apply_prompts_from_db_map(db_map: dict[str, str], *, log_loads: bool) -> None:
    global _prompt_team_context, _prompt_daily_template, _prompt_call_template
    _prompt_team_context = _pick_prompt(
        KV_PROMPT_TEAM,
        "team_context.txt",
        db_map,
        hardcoded_fallback=_HARDCODE_TEAM_CONTEXT,
        log_loads=log_loads,
    )
    _prompt_daily_template = _pick_prompt(
        KV_PROMPT_DAILY,
        "daily_summary.txt",
        db_map,
        hardcoded_fallback=None,
        log_loads=log_loads,
    )
    _prompt_call_template = _pick_prompt(
        KV_PROMPT_CALL,
        "call_summary.txt",
        db_map,
        hardcoded_fallback=None,
        log_loads=log_loads,
    )


def init_prompts() -> None:
    """Вызывать до Settings.from_env(): загружает промпты из БД или из prompts/*.txt."""
    keys = (KV_PROMPT_TEAM, KV_PROMPT_DAILY, KV_PROMPT_CALL)
    db_map, status = _fetch_key_value_prompts_from_mssql(keys)
    if status != "ok":
        db_map = {}
    _apply_prompts_from_db_map(db_map, log_loads=True)


def _prompts_database_refresh_enabled() -> bool:
    """Периодическая перезагрузка имеет смысл только при настроенной MS SQL и установленном pymssql."""
    host = os.getenv("DISCORD_BOT_PROMPTS_DB_HOST", "").strip()
    database = os.getenv("DISCORD_BOT_PROMPTS_DB_NAME", "").strip()
    user = os.getenv("DISCORD_BOT_PROMPTS_DB_USER", "").strip()
    password = os.getenv("DISCORD_BOT_PROMPTS_DB_PASSWORD", "").strip()
    if not (host and database and user and password):
        return False
    try:
        import pymssql  # noqa: F401
    except ImportError:
        return False
    return True


def refresh_prompts_from_database() -> None:
    """
    Повторная загрузка промптов из MS SQL без смены на файлы при ошибке БД.
    Вызывать из потока (например asyncio.to_thread), т.к. pymssql блокирующий.
    """
    keys = (KV_PROMPT_TEAM, KV_PROMPT_DAILY, KV_PROMPT_CALL)
    db_map, status = _fetch_key_value_prompts_from_mssql(
        keys,
        log_connection=False,
        log_error_exception=False,
    )
    if status != "ok":
        return
    old = (_prompt_team_context, _prompt_daily_template, _prompt_call_template)
    _apply_prompts_from_db_map(db_map, log_loads=False)
    new = (_prompt_team_context, _prompt_daily_template, _prompt_call_template)
    if old != new:
        logger.info("Промпты перезагружены из MS SQL (содержимое изменилось).")


SUMMARY_HEADER_MARKER = "## Ежедневное саммари"
CALLS_HEADER_MARKER = "## Саммари созвона"
# В папке call_recordings/<сессия>/ после финализации (пост или ошибка обработки).
CALL_RECORDINGS_FINALIZED_MARKER = ".dsb_call_finalized"

# Лимит длины содержимого одного сообщения в Discord (символы Unicode).
DISCORD_MESSAGE_CHAR_LIMIT = 2000

# Лимит размера аудиофайла для STT (некоторые API/прокси режут крупные файлы).
# Можно переопределить через OPENAI_STT_MAX_AUDIO_BYTES.
OPENAI_AUDIO_MAX_BYTES_DEFAULT = 24 * 1024 * 1024


def _wav_bytes_per_second(nchannels: int, sampwidth: int, framerate: int) -> float:
    return float(nchannels) * float(sampwidth) * float(framerate)


def _split_wav_to_temp_chunks(path: Path, max_bytes: int) -> list[tuple[Path, float, float]]:
    """
    Режет WAV на куски так, чтобы каждый файл был <= max_bytes (примерно).
    Возвращает список (chunk_path, start_sec, end_sec) по оригинальному времени дорожки.
    """
    import wave

    chunks: list[tuple[Path, float, float]] = []
    with wave.open(str(path), "rb") as w:
        nch = w.getnchannels()
        sw = w.getsampwidth()
        fr = w.getframerate()
        nframes = w.getnframes()
        bps = _wav_bytes_per_second(nch, sw, fr)
        if bps <= 0 or fr <= 0:
            return []

        # Данные WAV = frames * nch * sw (без RIFF-хедера). Добавим небольшой запас на заголовок.
        max_data_bytes = max(1, int(max_bytes) - 128)
        max_frames = max(1, int(max_data_bytes / (nch * sw)))

        base = path.parent / (path.stem + "_chunks")
        base.mkdir(parents=True, exist_ok=True)

        offset_frames = 0
        idx = 0
        while offset_frames < nframes:
            take = min(max_frames, nframes - offset_frames)
            w.setpos(offset_frames)
            data = w.readframes(take)
            if not data:
                break

            out = base / f"{path.stem}.part{idx:03d}.wav"
            with wave.open(str(out), "wb") as out_w:
                out_w.setnchannels(nch)
                out_w.setsampwidth(sw)
                out_w.setframerate(fr)
                out_w.writeframes(data)

            start_sec = float(offset_frames) / float(fr)
            end_sec = float(offset_frames + take) / float(fr)
            chunks.append((out, start_sec, end_sec))

            offset_frames += take
            idx += 1

    return chunks


def _split_wav_to_temp_chunks_timeboxed(
    path: Path,
    *,
    max_bytes: int,
    chunk_seconds: float,
    overlap_seconds: float,
) -> list[tuple[Path, float, float]]:
    """
    Режет WAV на последовательные куски фиксированной длительности (для более стабильной «хронологии»),
    с небольшим overlap на стыках, чтобы не терять слова на границе.
    Возвращает (chunk_path, start_sec, end_sec) в секундах от начала оригинального файла.
    """
    import wave

    if chunk_seconds <= 0:
        return _split_wav_to_temp_chunks(path, max_bytes=max_bytes)

    overlap_seconds = max(0.0, float(overlap_seconds))
    chunk_seconds = float(chunk_seconds)

    chunks: list[tuple[Path, float, float]] = []
    with wave.open(str(path), "rb") as w:
        nch = w.getnchannels()
        sw = w.getsampwidth()
        fr = w.getframerate()
        nframes = w.getnframes()
        if fr <= 0:
            return []

        # Ограничение по размеру + по времени.
        max_data_bytes = max(1, int(max_bytes) - 128)
        max_frames_by_bytes = max(1, int(max_data_bytes / (nch * sw)))
        frames_per_chunk_by_time = max(1, int(round(chunk_seconds * fr)))
        frames_overlap = min(frames_per_chunk_by_time - 1, int(round(overlap_seconds * fr))) if frames_per_chunk_by_time > 1 else 0
        frames_step = max(1, frames_per_chunk_by_time - frames_overlap)

        base = path.parent / (path.stem + "_chunks")
        base.mkdir(parents=True, exist_ok=True)

        offset_frames = 0
        idx = 0
        while offset_frames < nframes:
            take = min(frames_per_chunk_by_time, nframes - offset_frames)
            take = min(take, max_frames_by_bytes)
            w.setpos(offset_frames)
            data = w.readframes(take)
            if not data:
                break

            out = base / f"{path.stem}.t{idx:04d}.wav"
            with wave.open(str(out), "wb") as out_w:
                out_w.setnchannels(nch)
                out_w.setsampwidth(sw)
                out_w.setframerate(fr)
                out_w.writeframes(data)

            start_sec = float(offset_frames) / float(fr)
            end_sec = float(offset_frames + take) / float(fr)
            chunks.append((out, start_sec, end_sec))

            # Следующий кусок (с overlap).
            offset_frames += frames_step
            idx += 1

    return chunks

# Подсказка для OpenAI STT (Whisper / transcribe): контекст домена и требования к оформлению.
DEFAULT_OPENAI_STT_PROMPT_RU = (
    "Деловой созвон российской IT-компании Hyperschool (сервисы для покерных игроков).\n\n"
    "Участники — менеджеры и разработчики. Язык: русский, возможны английские термины.\n\n"
    "Предметная область — покер и финансы:\n"
    "EV, чип-EV, дисперсия, волатильность, ROI, винрейт, покер-рум, лимит, стейкинг, "
    "бэкинг, эквити, ран, хайролл, MTT, кэш, банкролл, даунстрик, апстрик, перебор, недобор, скам, аффилейт, "
    "названия покер румов (Poker Stars (старзы), Betclic, GGpoker (GG), iPoker, ACR, Uniber, Winamax).\n\n"
    "Предметная область — разработка и продукт:\n"
    "бэклог, спринт, деплой, PR, ревью, мёрдж, стейджинг, баг, фича, роадмап, "
    "дашборд, апи, эндпоинт, дедлайн, таска, релиз, репо, хотфикс.\n\n"
    "Названия и термины компании: Hyperschool, клиентский менеджер, отдел разработки.\n\n"
    "Расставляй знаки препинания и абзацы. Имена пиши с заглавной буквы. "
    "Числа записывай цифрами. Сохраняй английские аббревиатуры как есть (EV, PR, API, ROI).\n\n"
    "Транскрибируй только то, что реально произнесено; не добавляй вымышленные фразы."
)


@dataclass
class _SttPathResult:
    """Результат STT одного WAV: сегменты (start, end, text) в секундах от начала файла; skip_reason — отбраковка без вызова API."""

    segments: List[Tuple[float, float, str]]
    skip_reason: Optional[str] = None


def _wav_duration_sec_and_rms(path: Path) -> Optional[tuple[float, float]]:
    """
    Длительность и RMS для порога «тишины». Нельзя читать весь WAV в память:
    на длинных дорожках readframes + struct.unpack на все int16 даёт гигабайты RSS (tuple Python int) и OOM.
    """
    import math
    import struct
    import wave

    try:
        with wave.open(str(path), "rb") as wf:
            nch = wf.getnchannels()
            sw = wf.getsampwidth()
            fr = wf.getframerate()
            nframes = wf.getnframes()
            if fr <= 0 or nframes <= 0:
                return (0.0, 0.0)
            duration = float(nframes) / float(fr)
            if nch <= 0:
                return duration, 0.0

            # Записи бота — 16-bit PCM (см. _PerUserWaveSink). Считаем RMS потоково маленькими кусками.
            if sw == 2:
                sum_sq = 0.0
                scount = 0
                chunk_frames = 4096
                pos = 0
                while pos < nframes:
                    wf.setpos(pos)
                    take = min(chunk_frames, nframes - pos)
                    data = wf.readframes(take)
                    if not data:
                        break
                    ns = len(data) // 2
                    if ns <= 0:
                        break
                    for s in struct.unpack(f"<{ns}h", data[: ns * 2]):
                        sum_sq += float(s) * float(s)
                    scount += ns
                    pos += take
                rms = math.sqrt(sum_sq / scount) if scount else 0.0
                return duration, rms

            # Прочие форматы — только короткий префикс, без полного файла.
            wf.rewind()
            preview = wf.readframes(min(8000, nframes))
            if len(preview) < sw * nch:
                return duration, 0.0
            if sw == 4 and len(preview) >= 4:
                ni = len(preview) // 4
                samples = struct.unpack(f"<{ni}i", preview[: ni * 4])
                if samples:
                    ms = sum(float(s) * float(s) for s in samples) / len(samples)
                    return duration, math.sqrt(ms)
            return duration, 100.0
    except Exception:
        return None


def _cyrillic_letter_ratio(text: str) -> float:
    letters = [c for c in text if c.isalpha()]
    if not letters:
        return 0.0
    cyr = sum(1 for c in letters if "\u0400" <= c <= "\u04ff")
    return cyr / len(letters)


def _format_transcript_hms(seconds: float) -> str:
    """Время для строки транскрипта [ЧЧ:ММ:СС] (от начала дорожки участника)."""
    s = int(max(0.0, seconds))
    h, r = divmod(s, 3600)
    m, sec = divmod(r, 60)
    return f"{h:02d}:{m:02d}:{sec:02d}"


def _segments_from_openai_verbose(tr_obj: object, duration_sec: float) -> List[Tuple[float, float, str]]:
    """Достаёт segments из ответа verbose_json / json; иначе одна строка на всю дорожку."""
    if isinstance(tr_obj, str):
        t = tr_obj.strip()
        return [(0.0, max(0.0, duration_sec), t)] if t else []

    if isinstance(tr_obj, dict):
        text = (tr_obj.get("text") or "").strip()
        raw_segs = tr_obj.get("segments") or []
        out: List[Tuple[float, float, str]] = []
        for seg in raw_segs:
            if not isinstance(seg, dict):
                continue
            t = (seg.get("text") or "").strip()
            if not t:
                continue
            start = float(seg.get("start", 0.0))
            end = float(seg.get("end", start))
            out.append((start, end, t))
        if out:
            return out
        if text:
            return [(0.0, max(0.0, duration_sec), text)]
        return []

    text = (getattr(tr_obj, "text", None) or "").strip()
    raw_segs = getattr(tr_obj, "segments", None) or []
    out_loose: List[Tuple[float, float, str]] = []
    for seg in raw_segs:
        if isinstance(seg, dict):
            t = (seg.get("text") or "").strip()
            if not t:
                continue
            start = float(seg.get("start", 0.0))
            end = float(seg.get("end", start))
            out_loose.append((start, end, t))
        else:
            t = (getattr(seg, "text", None) or "").strip()
            if not t:
                continue
            start = float(getattr(seg, "start", 0.0))
            end = float(getattr(seg, "end", start))
            out_loose.append((start, end, t))
    if out_loose:
        return out_loose
    if text:
        return [(0.0, max(0.0, duration_sec), text)]
    return []


def _install_voice_recv_decode_patch() -> None:
    """
    Роутер voice_recv декодирует Opus сам (FEC / фейковые пакеты). Ручной decode в sink для wants_opus=True
    даёт тот же байтовый поток, но без этой логики — типичный результат: полный белый шум в WAV.

    Если libopus падает на отдельных кадрах — подставляем PLC / тишину и при необходимости создаём новый Decoder,
    чтобы не убивать поток и не ломать последующие кадры.
    """
    if voice_recv is None:
        return
    try:
        from discord.ext.voice_recv.opus import PacketDecoder
    except Exception:
        logger.exception("voice_recv PacketDecoder недоступен")
        return

    import discord.opus as d_opus

    _orig = PacketDecoder._decode_packet

    def _safe_decode(self, packet):
        try:
            return _orig(self, packet)
        except d_opus.OpusError:
            if self._decoder is None:
                silence = b"\x00" * (OpusDecoder.SAMPLES_PER_FRAME * OpusDecoder.SAMPLE_SIZE)
                return packet, silence
            try:
                pcm = self._decoder.decode(None, fec=False)
                if pcm:
                    return packet, pcm
            except d_opus.OpusError:
                pass
            self._decoder = d_opus.Decoder()
            silence = b"\x00" * (OpusDecoder.SAMPLES_PER_FRAME * OpusDecoder.SAMPLE_SIZE)
            logger.debug("voice_recv: сброс Opus Decoder после ошибки (ssrc=%s)", getattr(self, "ssrc", "?"))
            return packet, silence

    PacketDecoder._decode_packet = _safe_decode  # type: ignore[assignment]
    logger.info("Установлен патч стабильного декодирования voice_recv (PCM из библиотеки).")


def _install_voice_recv_dave_decrypt_patch() -> None:
    """
    Discord 2.x: голос может идти через DAVE (E2EE). После RTP decrypt payload — не сырой Opus,
    а результат encrypt_opus; voice_recv кормит это в libopus → белый шум. Снимаем слой DAVE
    через dave_session.decrypt до jitter buffer / Opus decode.
    """
    if voice_recv is None:
        return
    try:
        import davey
        from discord.ext.voice_recv.opus import PacketDecoder
        from discord.ext.voice_recv.rtp import OPUS_SILENCE
    except Exception:
        logger.exception("voice_recv DAVE-патч: нет зависимостей (davey / voice_recv.opus)")
        return

    _orig_push = PacketDecoder.push_packet

    def _dave_unwrap_before_buffer(self, packet: object) -> None:
        raw = getattr(packet, "decrypted_data", None)
        if not raw or not isinstance(raw, (bytes, bytearray)):
            return
        if raw == OPUS_SILENCE:
            return
        vc = self.sink.voice_client
        state = getattr(vc, "_connection", None)
        if state is None or not getattr(state, "can_encrypt", False):
            return
        ds = getattr(state, "dave_session", None)
        if ds is None or not getattr(ds, "ready", False):
            return
        user_id = vc._get_id_from_ssrc(self.ssrc)  # type: ignore[attr-defined]
        if user_id is None:
            return
        me = vc.guild.me if getattr(vc, "guild", None) else None
        if me is not None and user_id == me.id:
            return
        try:
            plain = ds.decrypt(int(user_id), davey.MediaType.audio, bytes(raw))
        except Exception:
            if ds.can_passthrough(int(user_id)):
                return
            logger.debug(
                "DAVE decrypt не удался (ssrc=%s user=%s), оставляем payload как есть",
                self.ssrc,
                user_id,
                exc_info=True,
            )
            return
        if plain:
            packet.decrypted_data = plain  # type: ignore[attr-defined]

    def _push_packet(self, packet):  # type: ignore[no-untyped-def]
        _dave_unwrap_before_buffer(self, packet)
        return _orig_push(self, packet)

    PacketDecoder.push_packet = _push_packet  # type: ignore[assignment]
    logger.info("Установлен патч DAVE: входящий Opus расшифровывается перед декодером (voice_recv).")


def _has_unclosed_discord_bracket(s: str) -> bool:
    """Обрезка посередине тега <@...>, <@&...> или <#...>."""
    for marker in ("<@", "<#"):
        j = s.rfind(marker)
        if j == -1:
            continue
        if s.find(">", j) == -1:
            return True
    return False


def _ends_with_truncated_url(s: str) -> bool:
    """Последний http(s)-URL в строке не помещается целиком (обрезан по длине чанка)."""
    i = max(s.rfind("https://"), s.rfind("http://"))
    if i == -1:
        return False
    m = re.match(r"https?://\S*", s[i:])
    if not m:
        return False
    return i + len(m.group(0)) > len(s)


def _next_safe_chunk_end(text: str, start: int, max_end: int, min_chunk: int) -> int:
    """
    Индекс конца чанка (exclusive): не больше max_end, стараемся не рвать URL и Discord-теги.
    Если уложиться нельзя — жёсткий обрез по max_end.
    """
    max_end = min(max_end, len(text))
    if start >= max_end:
        return max_end
    cut = max_end
    floor = start + min(min_chunk, cut - start)

    region = text[start:max_end]
    min_len = min_chunk
    last_nl = region.rfind("\n")
    if last_nl + 1 >= min_len:
        cut_nl = start + last_nl + 1
        piece_nl = text[start:cut_nl]
        if not _has_unclosed_discord_bracket(piece_nl) and not _ends_with_truncated_url(piece_nl):
            return cut_nl

    while cut > floor:
        piece = text[start:cut]
        if not _has_unclosed_discord_bracket(piece) and not _ends_with_truncated_url(piece):
            return cut
        if _ends_with_truncated_url(piece):
            rel = max(piece.rfind("https://"), piece.rfind("http://"))
            if rel >= 0:
                new_cut = start + rel
                if new_cut < cut and new_cut > start:
                    cut = new_cut
                    continue
        if _has_unclosed_discord_bracket(piece):
            rel_at = piece.rfind("<@")
            rel_ch = piece.rfind("<#")
            rel = max(rel_at, rel_ch)
            if rel >= 0:
                new_cut = start + rel
                if new_cut < cut and new_cut > start:
                    cut = new_cut
                    continue
        cut -= 1

    return max_end


def split_summary_text_for_discord(
    text: str,
    first_chunk_body_limit: int,
    continuation_limit: int = DISCORD_MESSAGE_CHAR_LIMIT,
) -> List[str]:
    """
    Режет текст на части под лимит Discord. Первый лимит — только тело (без префикса заголовка).
    Старается начинать новый чанк до обрыва ссылки или <@ / <# тега.
    """
    chunks: List[str] = []
    pos = 0
    first = True
    min_chunk = 32

    while pos < len(text):
        limit = first_chunk_body_limit if first else continuation_limit
        first = False
        end = min(pos + limit, len(text))
        if end >= len(text):
            chunks.append(text[pos:])
            break

        cut = _next_safe_chunk_end(text, pos, end, min_chunk)
        if cut <= pos:
            cut = end
        chunks.append(text[pos:cut])
        pos = cut

    return chunks


def normalize_summary_text(summary_text: str) -> str:
    """
    Убирает дубли заголовка, чтобы не получить:
    "## Ежедневное саммари" (префикс) + "Ежедневное саммари" (внутри ответа модели).
    """
    s = (summary_text or "").lstrip()
    if not s:
        return s

    # Удаляем повторяющиеся заголовки в самом начале (markdown и plain).
    header_pat = re.compile(r"^(?:\s*##\s*Ежедневное\s+саммари\s*\n+|\s*Ежедневное\s+саммари\s*\n+)+", re.IGNORECASE)
    s2 = header_pat.sub("", s).lstrip()
    return s2 if s2 else s


@dataclass
class Settings:
    discord_token: str
    anthropic_api_key: str
    model_name: str
    summary_channel_id: int
    message_limit: int
    lookback_hours: int
    command_prefix: str
    max_input_chars: int
    max_channel_chars: int
    company_context: str
    previous_summaries_fetch_limit: int
    previous_summaries_max_chars: int
    schedule_enabled: bool
    schedule_hour: int
    schedule_minute: int
    schedule_timezone: str
    schedule_guild_id: Optional[int]
    excluded_summary_channel_names: frozenset[str]
    calls_enabled: bool
    calls_summary_channel_id: Optional[int]
    stt_provider: str
    openai_api_key: str
    openai_stt_model: str
    openai_stt_language: str
    openai_stt_prompt: str
    openai_stt_use_chunking_auto: bool
    openai_stt_min_duration_sec: float
    openai_stt_min_rms: float
    openai_stt_min_cyrillic_ratio: float
    call_recordings_retention_minutes: int
    openai_stt_max_audio_bytes: int
    openai_stt_chunk_seconds: float
    openai_stt_chunk_overlap_seconds: float

    @staticmethod
    def from_env() -> "Settings":
        discord_token = os.getenv("DISCORD_BOT_TOKEN", "").strip()
        anthropic_api_key = os.getenv("ANTHROPIC_API_KEY", "").strip()
        model_name = os.getenv("ANTHROPIC_MODEL", "claude-opus-4-6")
        summary_channel_id = int(os.getenv("SUMMARY_CHANNEL_ID", "0"))
        message_limit = int(os.getenv("MESSAGE_LIMIT", "3000"))
        lookback_hours = int(os.getenv("LOOKBACK_HOURS", "24"))
        command_prefix = os.getenv("COMMAND_PREFIX", "!")
        max_input_chars = int(os.getenv("MAX_INPUT_CHARS", "180000"))
        max_channel_chars = int(os.getenv("MAX_CHANNEL_CHARS", "12000"))
        company_context = os.getenv("COMPANY_CONTEXT", "").strip() or _prompt_team_context
        previous_summaries_fetch_limit = int(os.getenv("PREVIOUS_SUMMARIES_FETCH_LIMIT", "150"))
        previous_summaries_max_chars = int(os.getenv("PREVIOUS_SUMMARIES_MAX_CHARS", "80000"))
        schedule_enabled = os.getenv("SCHEDULE_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
        schedule_hour = int(os.getenv("SCHEDULE_HOUR", "3"))
        schedule_minute = int(os.getenv("SCHEDULE_MINUTE", "0"))
        schedule_timezone = os.getenv("SCHEDULE_TIMEZONE", "Europe/Moscow").strip() or "Europe/Moscow"
        sg = os.getenv("SCHEDULE_GUILD_ID", "").strip()
        schedule_guild_id = int(sg) if sg else None
        excluded_raw = os.getenv("EXCLUDED_CHANNELS", "omnidesk")
        excluded_summary_channel_names = frozenset(
            p.strip().lower() for p in excluded_raw.split(",") if p.strip()
        )

        calls_enabled = os.getenv("CALLS_ENABLED", "false").strip().lower() in ("1", "true", "yes", "on")
        calls_summary_raw = os.getenv("CALLS_SUMMARY_CHANNEL_ID", "").strip()
        calls_summary_channel_id = int(calls_summary_raw) if calls_summary_raw else None
        stt_provider = os.getenv("STT_PROVIDER", "openai").strip().lower() or "openai"
        openai_api_key = os.getenv("OPENAI_API_KEY", "").strip()
        openai_stt_model = os.getenv("OPENAI_STT_MODEL", "gpt-4o-transcribe").strip() or "gpt-4o-transcribe"
        openai_stt_language = os.getenv("OPENAI_STT_LANGUAGE", "ru").strip()
        stt_prompt_raw = os.getenv("OPENAI_STT_PROMPT", "").strip()
        if stt_prompt_raw in ("-", "OFF", "off", "NONE", "none"):
            openai_stt_prompt = ""
        elif stt_prompt_raw:
            openai_stt_prompt = stt_prompt_raw
        else:
            openai_stt_prompt = DEFAULT_OPENAI_STT_PROMPT_RU
        chunk_raw = os.getenv("OPENAI_STT_CHUNKING_AUTO", "true").strip().lower()
        openai_stt_use_chunking_auto = chunk_raw in ("1", "true", "yes", "on")
        openai_stt_min_duration_sec = float(os.getenv("OPENAI_STT_MIN_DURATION_SEC", "0.35"))
        openai_stt_min_rms = float(os.getenv("OPENAI_STT_MIN_RMS", "45"))
        openai_stt_min_cyrillic_ratio = float(os.getenv("OPENAI_STT_MIN_CYRILLIC_RATIO", "0.04"))
        call_recordings_retention_minutes = int(os.getenv("CALL_RECORDINGS_RETENTION_MINUTES", "180"))
        openai_stt_max_audio_bytes = int(os.getenv("OPENAI_STT_MAX_AUDIO_BYTES", str(OPENAI_AUDIO_MAX_BYTES_DEFAULT)))
        openai_stt_chunk_seconds = float(os.getenv("OPENAI_STT_CHUNK_SECONDS", "120"))
        openai_stt_chunk_overlap_seconds = float(os.getenv("OPENAI_STT_CHUNK_OVERLAP_SECONDS", "1.0"))

        if not discord_token:
            raise ValueError("DISCORD_BOT_TOKEN не задан.")
        if not anthropic_api_key:
            raise ValueError("ANTHROPIC_API_KEY не задан.")
        if summary_channel_id <= 0:
            raise ValueError("SUMMARY_CHANNEL_ID должен быть положительным числом.")
        if calls_enabled and not calls_summary_channel_id:
            raise ValueError("CALLS_ENABLED=true, но CALLS_SUMMARY_CHANNEL_ID не задан.")
        if calls_enabled and stt_provider == "openai" and not openai_api_key:
            raise ValueError("CALLS_ENABLED=true и STT_PROVIDER=openai, но OPENAI_API_KEY не задан.")

        return Settings(
            discord_token=discord_token,
            anthropic_api_key=anthropic_api_key,
            model_name=model_name,
            summary_channel_id=summary_channel_id,
            message_limit=message_limit,
            lookback_hours=lookback_hours,
            command_prefix=command_prefix,
            max_input_chars=max_input_chars,
            max_channel_chars=max_channel_chars,
            company_context=company_context,
            previous_summaries_fetch_limit=previous_summaries_fetch_limit,
            previous_summaries_max_chars=previous_summaries_max_chars,
            schedule_enabled=schedule_enabled,
            schedule_hour=schedule_hour,
            schedule_minute=schedule_minute,
            schedule_timezone=schedule_timezone,
            schedule_guild_id=schedule_guild_id,
            excluded_summary_channel_names=excluded_summary_channel_names,
            calls_enabled=calls_enabled,
            calls_summary_channel_id=calls_summary_channel_id,
            stt_provider=stt_provider,
            openai_api_key=openai_api_key,
            openai_stt_model=openai_stt_model,
            openai_stt_language=openai_stt_language,
            openai_stt_prompt=openai_stt_prompt,
            openai_stt_use_chunking_auto=openai_stt_use_chunking_auto,
            openai_stt_min_duration_sec=openai_stt_min_duration_sec,
            openai_stt_min_rms=openai_stt_min_rms,
            openai_stt_min_cyrillic_ratio=openai_stt_min_cyrillic_ratio,
            call_recordings_retention_minutes=call_recordings_retention_minutes,
            openai_stt_max_audio_bytes=openai_stt_max_audio_bytes,
            openai_stt_chunk_seconds=openai_stt_chunk_seconds,
            openai_stt_chunk_overlap_seconds=openai_stt_chunk_overlap_seconds,
        )


@dataclass
class _CallSession:
    guild_id: int
    voice_channel_id: int
    started_at_utc: datetime
    base_dir: Path
    voice_client: object
    sink: object


_VoiceRecvAudioSinkBase = voice_recv.AudioSink if voice_recv is not None else object  # type: ignore[attr-defined]


class _PerUserWaveSink(_VoiceRecvAudioSinkBase):
    """Запись PCM в WAV; декодирование Opus только в voice_recv.PacketDecoder (см. патч)."""

    def __init__(self, base_dir: Path):
        if voice_recv is None:
            raise RuntimeError("voice_recv недоступен. Установите discord-ext-voice-recv и PyNaCl.")
        self._base_dir = base_dir
        self._lock = threading.Lock()
        self._wav_by_user: dict[int, tuple[Path, object]] = {}
        self._files: dict[int, Path] = {}
        super().__init__()

    def wants_opus(self) -> bool:
        # False: в sink приходит готовый PCM из PacketDecoder (включая FEC / фейковые пакеты).
        return False

    @property
    def files(self) -> dict[int, Path]:
        return dict(self._files)

    def write(self, user, data):  # called from a thread by voice_recv
        import wave

        if user is None:
            return
        user_id = getattr(user, "id", None)
        if not isinstance(user_id, int):
            return
        if data is None:
            return
        pcm = getattr(data, "pcm", None)
        if not isinstance(pcm, (bytes, bytearray)) or not pcm:
            return

        with self._lock:
            if user_id not in self._wav_by_user:
                path = self._base_dir / f"user_{user_id}.wav"
                wf = wave.open(str(path), "wb")
                wf.setnchannels(OpusDecoder.CHANNELS)
                wf.setsampwidth(OpusDecoder.SAMPLE_SIZE // OpusDecoder.CHANNELS)
                wf.setframerate(OpusDecoder.SAMPLING_RATE)
                self._wav_by_user[user_id] = (path, wf)
                self._files[user_id] = path
            _, wf = self._wav_by_user[user_id]
            wf.writeframes(pcm)

    def cleanup(self):
        with self._lock:
            for _, wf in self._wav_by_user.values():
                try:
                    wf.close()
                except Exception:
                    pass
            self._wav_by_user.clear()


class DailySummaryBot(discord.Client):
    def __init__(self, settings: Settings):
        # Только нужное для чтения текста сообщений в гильдии (без лишних флагов из Intents.default() → all()).
        intents = discord.Intents.none()
        intents.guilds = True
        intents.guild_messages = True
        intents.message_content = True
        intents.voice_states = True
        # Ники на сервере для саммари созвонов (включите Server Members Intent в портале приложения).
        intents.members = True
        super().__init__(intents=intents)
        self.settings = settings
        self.anthropic = Anthropic(api_key=settings.anthropic_api_key)
        self._openai = OpenAI(api_key=settings.openai_api_key) if (OpenAI and settings.openai_api_key) else None
        self._scheduled_loop: Optional[tasks.Loop] = None
        self._prompts_refresh_loop: Optional[tasks.Loop] = None
        self._call_sessions: dict[tuple[int, int], _CallSession] = {}
        # Голос: один VC на гильдию — если люди зашли в другой канал, пока бот уже пишет первый, кладём id сюда и стартуем после disconnect.
        self._deferred_call_channels: dict[int, set[int]] = {}
        self._call_recordings_sweeper_loop: Optional[tasks.Loop] = None
        # Время старта процесса (UTC): папки записи с меткой в имени раньше этого — «до рестарта».
        self._process_started_at_utc = datetime.now(timezone.utc)
        self._orphan_call_recovery_scheduled = False

    async def setup_hook(self) -> None:
        # Планировщик ежедневного саммари (опционально).
        if not self.settings.schedule_enabled:
            logger.info("Планировщик выключен (SCHEDULE_ENABLED=false).")
        else:
            try:
                tz = ZoneInfo(self.settings.schedule_timezone)
            except ZoneInfoNotFoundError:
                logger.error(
                    "Не найдена таймзона %r. На Windows установите: .\\.venv\\Scripts\\python -m pip install tzdata",
                    self.settings.schedule_timezone,
                )
                return
            except Exception:
                logger.exception("Ошибка таймзоны SCHEDULE_TIMEZONE=%r", self.settings.schedule_timezone)
                return
            run_at = dt_time(
                self.settings.schedule_hour,
                self.settings.schedule_minute,
                tzinfo=tz,
            )

            @tasks.loop(time=run_at)
            async def scheduled_daily_summary() -> None:
                await self._run_scheduled_summary()

            @scheduled_daily_summary.before_loop
            async def before_scheduled() -> None:
                await self.wait_until_ready()

            self._scheduled_loop = scheduled_daily_summary
            scheduled_daily_summary.start()
            logger.info(
                "Планировщик: каждый день в %02d:%02d (%s)",
                self.settings.schedule_hour,
                self.settings.schedule_minute,
                self.settings.schedule_timezone,
            )

        # Голос: sweep старых записей, чтобы не копились после рестартов/падений.
        self._maybe_start_call_recordings_sweeper()

        if _prompts_database_refresh_enabled():

            @tasks.loop(minutes=1)
            async def refresh_prompts_from_mssql() -> None:
                try:
                    await asyncio.to_thread(refresh_prompts_from_database)
                    if not os.getenv("COMPANY_CONTEXT", "").strip():
                        self.settings.company_context = _prompt_team_context
                except Exception:
                    logger.exception("Ошибка фоновой перезагрузки промптов из MS SQL")

            @refresh_prompts_from_mssql.before_loop
            async def before_prompts_refresh() -> None:
                await self.wait_until_ready()

            self._prompts_refresh_loop = refresh_prompts_from_mssql
            refresh_prompts_from_mssql.start()
            logger.info("Промпты из MS SQL: автообновление каждую минуту.")

    def _maybe_start_call_recordings_sweeper(self) -> None:
        if not self.settings.calls_enabled:
            return
        minutes = int(getattr(self.settings, "call_recordings_retention_minutes", 180))
        if minutes < 0:
            return
        if self._call_recordings_sweeper_loop is not None:
            return

        interval_min = 15

        @tasks.loop(minutes=interval_min)
        async def sweep_call_recordings() -> None:
            try:
                await self._sweep_call_recordings_once(minutes)
            except Exception:
                logger.exception("Ошибка sweep очистки call_recordings")

        @sweep_call_recordings.before_loop
        async def before_sweep() -> None:
            await self.wait_until_ready()

        self._call_recordings_sweeper_loop = sweep_call_recordings
        sweep_call_recordings.start()
        logger.info(
            "Sweep call_recordings: каждые %s мин удалять папки старше %s мин",
            interval_min,
            minutes,
        )

    async def _sweep_call_recordings_once(self, retention_minutes: int) -> None:
        """
        Удаляет каталоги call_recordings/* старше retention_minutes.
        Не зависит от ранее запланированных asyncio.sleep (которые теряются при рестарте процесса).
        """
        base = Path("call_recordings")
        try:
            if not base.exists() or not base.is_dir():
                return
        except Exception:
            return

        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(minutes=float(retention_minutes))

        # Не трогаем каталоги активных сессий.
        active_dirs: set[Path] = set()
        for s in (self._call_sessions or {}).values():
            try:
                bd = getattr(s, "base_dir", None)
                if bd:
                    active_dirs.add(Path(bd).resolve())
            except Exception:
                pass

        candidates: list[Path] = []
        try:
            for p in base.iterdir():
                if not p.is_dir():
                    continue
                try:
                    rp = p.resolve()
                except Exception:
                    rp = p
                if rp in active_dirs:
                    continue

                # Сначала пробуем распарсить дату из имени (UTC).
                _, _, started = self._parse_call_dir_name(p.name)
                if started is not None:
                    if started <= cutoff:
                        candidates.append(p)
                    continue

                # Фоллбэк: по mtime директории, если имя не распознано.
                try:
                    mtime = datetime.fromtimestamp(p.stat().st_mtime, tz=timezone.utc)
                    if mtime <= cutoff:
                        candidates.append(p)
                except Exception:
                    continue
        except Exception:
            return

        if not candidates:
            return

        # Удаляем от самых старых (стабильный порядок).
        candidates.sort(key=lambda x: x.name)
        for p in candidates:
            try:
                await asyncio.to_thread(shutil.rmtree, p, True)
                logger.info("Sweep: удалена папка записей созвона (retention=%s мин): %s", retention_minutes, p)
            except Exception:
                logger.exception("Sweep: не удалось удалить папку записей созвона: %s", p)

    async def on_ready(self) -> None:
        logger.info("Бот запущен как %s (id=%s)", self.user, self.user.id)
        logger.info("Команда ручного запуска: %ssummarize", self.settings.command_prefix)
        if self.settings.calls_enabled:
            logger.info("Саммари созвонов включено (CALLS_ENABLED=true).")
            if not self._orphan_call_recovery_scheduled:
                self._orphan_call_recovery_scheduled = True
                asyncio.create_task(self._recover_orphan_call_recordings())

    def _guilds_for_schedule(self) -> List[discord.Guild]:
        if self.settings.schedule_guild_id is not None:
            g = self.get_guild(self.settings.schedule_guild_id)
            if g is None:
                logger.error("SCHEDULE_GUILD_ID=%s — сервер не найден среди guilds бота.", self.settings.schedule_guild_id)
                return []
            return [g]
        if len(self.guilds) == 1:
            return list(self.guilds)
        logger.error(
            "Бот состоит в %s серверах — для планировщика задайте SCHEDULE_GUILD_ID (ID гильдии).",
            len(self.guilds),
        )
        return []

    async def _run_scheduled_summary(self) -> None:
        logger.info("Старт планового ежедневного саммари")
        targets = self._guilds_for_schedule()
        if not targets:
            logger.warning("Плановое саммари пропущено: нет целевого сервера (проверь SCHEDULE_GUILD_ID).")
            return
        for guild in targets:
            try:
                summary = await self.build_daily_summary(guild)
                await self.send_summary(summary)
                logger.info("Плановое саммари отправлено: %s", guild.name)
            except Exception:
                logger.exception("Ошибка планового саммари для сервера %s", guild.name)

    async def on_message(self, message: discord.Message) -> None:
        if message.author.bot:
            return

        # Ручная обработка уже записанного созвона из папки call_recordings (ретро-режим).
        # Формат: !summarize_call <путь_к_папке_записи_или_имя_папки>
        # Примеры:
        # - !summarize_call g106..._vc109..._20260401_093642
        # - !summarize_call D:\Job\discord-daily-summary-bot\call_recordings\g...\ (Windows)
        if message.content.strip().startswith(f"{self.settings.command_prefix}summarize_call"):
            try:
                await self._handle_summarize_call_command(message)
            except Exception as exc:
                logger.exception("Ошибка summarize_call")
                await message.channel.send(f"Не удалось обработать запись созвона: {exc}")
            return

        if message.content.strip() == f"{self.settings.command_prefix}summarize":
            await message.channel.send("Собираю сообщения и готовлю саммари, это займет немного времени...")
            try:
                summary = await self.build_daily_summary(message.guild)
                await self.send_summary(summary)
            except Exception as exc:
                logger.exception("Ошибка при создании саммари")
                await message.channel.send(f"Не удалось построить саммари: {exc}")

    def _parse_call_dir_name(self, name: str) -> tuple[int, int, Optional[datetime]]:
        """
        Папка записи: g<GUILD>_vc<CHANNEL>_<UTC_YYYYMMDD>_<HHMMSS>
        Возвращает (guild_id, voice_channel_id, started_at_utc|None).
        """
        m = re.match(r"^g(\d+)_vc(\d+)_(\d{8})_(\d{6})$", name)
        if not m:
            raise ValueError(
                "Ожидалась папка формата g<GUILD>_vc<CHANNEL>_<UTC_YYYYMMDD>_<HHMMSS>, например "
                "g1062741507938996354_vc1092388882210893865_20260401_093642"
            )
        gid = int(m.group(1))
        vcid = int(m.group(2))
        try:
            dt = datetime.strptime(m.group(3) + m.group(4), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        except Exception:
            dt = None
        return gid, vcid, dt

    async def _handle_summarize_call_command(self, message: discord.Message) -> None:
        if not self.settings.calls_enabled:
            await message.channel.send("Саммари созвонов выключено (CALLS_ENABLED=false).")
            return
        if message.guild is None:
            await message.channel.send("Не удалось определить сервер (guild).")
            return

        raw = message.content.strip()
        parts = raw.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip():
            await message.channel.send(
                "Укажи папку записи. Пример:\n"
                f"`{self.settings.command_prefix}summarize_call g106..._vc109..._20260401_093642`"
            )
            return

        arg = parts[1].strip().strip('"').strip("'")
        p = Path(arg)
        if not p.is_absolute():
            # Имя папки -> call_recordings/<name>
            p = Path("call_recordings") / arg
        p = p.resolve()

        if not p.exists() or not p.is_dir():
            await message.channel.send(f"Папка не найдена: `{p}`")
            return

        gid, vcid, started_at = self._parse_call_dir_name(p.name)
        if gid != message.guild.id:
            await message.channel.send(
                f"Папка относится к другому серверу: g={gid}, текущий guild={message.guild.id}."
            )
            return

        vc = message.guild.get_channel(vcid)
        if vc is None or not isinstance(vc, discord.VoiceChannel):
            await message.channel.send(f"Голосовой канал не найден по id={vcid} в этом сервере.")
            return

        wav_files_by_user: dict[int, Path] = {}
        for wav in sorted(p.glob("user_*.wav")):
            m = re.match(r"^user_(\d+)\.wav$", wav.name)
            if not m:
                continue
            uid = int(m.group(1))
            wav_files_by_user[uid] = wav

        if not wav_files_by_user:
            await message.channel.send("В папке нет файлов `user_*.wav`.")
            return

        session = _CallSession(
            guild_id=gid,
            voice_channel_id=vcid,
            started_at_utc=started_at or datetime.now(timezone.utc),
            base_dir=p,
            voice_client=None,
            sink=None,
        )

        await message.channel.send(
            f"Ок, пересобираю саммари созвона из `{p.name}` (WAV файлов: {len(wav_files_by_user)})."
        )
        await self._finalize_call_summary_safe(message.guild, vc, session, wav_files_by_user)

    def _mark_call_recording_dir_finalized(self, base_dir: Path) -> None:
        try:
            (base_dir / CALL_RECORDINGS_FINALIZED_MARKER).write_text(
                datetime.now(timezone.utc).isoformat() + "\n",
                encoding="utf-8",
            )
        except Exception:
            logger.warning("Не удалось записать маркер финализации записи созвона: %s", base_dir)

    async def _recover_orphan_call_recordings(self) -> None:
        """
        После рестарта процесса во время созвона WAV остаются на диске без финализации.
        Подхватываем папки с user_*.wav без маркера, если метка времени в имени папки
        раньше запуска текущего процесса (не пересекаемся с только что созданной сессией).
        """
        if not self.settings.calls_enabled:
            return
        try:
            await asyncio.sleep(3)
            base = Path("call_recordings")
            if not base.is_dir():
                return
            process_start = self._process_started_at_utc
            candidates: list[tuple[Path, int, int, datetime, dict[int, Path]]] = []
            for child in sorted(base.iterdir()):
                if not child.is_dir():
                    continue
                if (child / CALL_RECORDINGS_FINALIZED_MARKER).exists():
                    continue
                try:
                    gid, vcid, started_at = self._parse_call_dir_name(child.name)
                except ValueError:
                    continue
                if started_at is None:
                    continue
                if started_at >= process_start:
                    continue
                wav_map: dict[int, Path] = {}
                for wav in sorted(child.glob("user_*.wav")):
                    m = re.match(r"^user_(\d+)\.wav$", wav.name)
                    if not m:
                        continue
                    wav_map[int(m.group(1))] = wav
                if not wav_map:
                    continue
                candidates.append((child, gid, vcid, started_at, wav_map))

            if not candidates:
                return

            logger.info(
                "Восстановление после рестарта: найдено %s папок записи без маркера финализации "
                "(если саммари уже отправляли вручную — создайте пустой файл %s в папке, чтобы пропустить).",
                len(candidates),
                CALL_RECORDINGS_FINALIZED_MARKER,
            )
            for child, gid, vcid, started_at, wav_map in candidates:
                guild = self.get_guild(gid)
                if guild is None:
                    logger.warning(
                        "Восстановление %s пропущено: сервер g=%s не найден среди guilds бота.",
                        child.name,
                        gid,
                    )
                    continue
                vc_ch = guild.get_channel(vcid)
                if vc_ch is None or not isinstance(vc_ch, discord.VoiceChannel):
                    vch = cast(
                        discord.VoiceChannel,
                        SimpleNamespace(id=vcid, name=f"channel-{vcid}"),
                    )
                else:
                    vch = vc_ch
                session = _CallSession(
                    guild_id=gid,
                    voice_channel_id=vcid,
                    started_at_utc=started_at,
                    base_dir=child,
                    voice_client=None,
                    sink=None,
                )
                try:
                    logger.info(
                        "Восстановление созвона из %s (WAV: %s, #%s)",
                        child.name,
                        len(wav_map),
                        getattr(vch, "name", vcid),
                    )
                    await self._finalize_call_summary_safe(guild, vch, session, wav_map)
                except Exception:
                    logger.exception("Ошибка восстановления созвона из папки %s", child.name)
        except Exception:
            logger.exception("Сбой сканирования call_recordings для восстановления после рестарта")

    async def on_voice_state_update(
        self,
        member: discord.Member,
        before: discord.VoiceState | None,
        after: discord.VoiceState | None,
    ) -> None:
        if not self.settings.calls_enabled:
            return
        if member.bot:
            return
        if member.guild is None:
            return

        before_ch = before.channel if before else None
        after_ch = after.channel if after else None

        affected: set[discord.VoiceChannel] = set()
        if isinstance(before_ch, discord.VoiceChannel):
            affected.add(before_ch)
        if isinstance(after_ch, discord.VoiceChannel):
            affected.add(after_ch)
        if not affected:
            return

        for ch in affected:
            try:
                await self._maybe_start_or_stop_call(member.guild, ch)
            except Exception:
                logger.exception("Ошибка обработки voice состояния для канала %s", getattr(ch, "name", "?"))

    def _non_bot_members_in_voice(self, ch: discord.VoiceChannel) -> list[discord.Member]:
        return [m for m in ch.members if not m.bot]

    async def _maybe_start_or_stop_call(self, guild: discord.Guild, ch: discord.VoiceChannel) -> None:
        key = (guild.id, ch.id)
        members = self._non_bot_members_in_voice(ch)

        if members and key not in self._call_sessions:
            # Discord client может уже быть подключен к голосу (срабатывание нескольких voice_state_update подряд
            # или конкурентные старты). В этом случае не пытаемся коннектиться повторно.
            existing_vc = getattr(guild, "voice_client", None)
            if existing_vc is not None and getattr(existing_vc, "is_connected", lambda: True)():
                self._deferred_call_channels.setdefault(guild.id, set()).add(ch.id)
                logger.warning(
                    "Созвон: отложен старт для #%s (channel_id=%s) — бот уже в другом голосовом канале (guild=%s). "
                    "Запись начнётся после завершения текущей сессии.",
                    getattr(ch, "name", "?"),
                    ch.id,
                    guild.id,
                )
                return
            await self._start_call_session(guild, ch)
            return

        if not members and key in self._call_sessions:
            await self._stop_call_session(guild, ch)
            return

    async def _start_call_session(self, guild: discord.Guild, ch: discord.VoiceChannel) -> None:
        if voice_recv is None:
            raise RuntimeError("Не установлен discord-ext-voice-recv. Поставьте зависимости из requirements.txt.")

        base_dir = Path("call_recordings") / f"g{guild.id}_vc{ch.id}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
        base_dir.mkdir(parents=True, exist_ok=True)

        vc = await ch.connect(cls=voice_recv.VoiceRecvClient)
        sink = _PerUserWaveSink(base_dir)

        self._call_sessions[(guild.id, ch.id)] = _CallSession(
            guild_id=guild.id,
            voice_channel_id=ch.id,
            started_at_utc=datetime.now(timezone.utc),
            base_dir=base_dir,
            voice_client=vc,
            sink=sink,
        )

        def _after_listen(err: Exception | None):
            if err:
                logger.error("Voice listen after() error: %r", err)

        vc.listen(sink, after=_after_listen)
        try:
            mode = getattr(vc, "mode", None)
            dave_v = getattr(getattr(vc, "_connection", None), "dave_protocol_version", None)
            logger.info(
                "Созвон начался: %s / #%s (RTP mode=%s, dave_protocol_version=%s)",
                guild.name,
                ch.name,
                mode,
                dave_v,
            )
        except Exception:
            logger.info("Созвон начался: %s / #%s", guild.name, ch.name)

    async def _stop_call_session(self, guild: discord.Guild, ch: discord.VoiceChannel) -> None:
        key = (guild.id, ch.id)
        session = self._call_sessions.pop(key, None)
        if session is None:
            return

        vc = session.voice_client
        sink = session.sink

        try:
            try:
                vc.stop_listening()
            except Exception:
                pass
            try:
                vc.stop()
            except Exception:
                pass
            try:
                await vc.disconnect(force=True)
            except Exception:
                pass
        finally:
            try:
                sink.cleanup()
            except Exception:
                pass

        wav_files = getattr(sink, "files", {}) or {}
        logger.info("Созвон завершён: %s / #%s. Файлов: %s", guild.name, ch.name, len(wav_files))
        asyncio.create_task(self._finalize_call_summary_safe(guild, ch, session, wav_files))
        await self._try_start_deferred_or_pending_call(guild)

    def _prune_deferred_call_channels(self, guild: discord.Guild) -> None:
        pending = self._deferred_call_channels.get(guild.id)
        if not pending:
            return
        remove: list[int] = []
        for cid in pending:
            vch = guild.get_channel(cid)
            if vch is None or not isinstance(vch, discord.VoiceChannel):
                remove.append(cid)
                continue
            if not self._non_bot_members_in_voice(vch):
                remove.append(cid)
        for cid in remove:
            pending.discard(cid)
        if not pending:
            self._deferred_call_channels.pop(guild.id, None)

    async def _try_start_deferred_or_pending_call(self, guild: discord.Guild) -> None:
        if not self.settings.calls_enabled or voice_recv is None:
            return
        existing_vc = getattr(guild, "voice_client", None)
        if existing_vc is not None and getattr(existing_vc, "is_connected", lambda: True)():
            return

        self._prune_deferred_call_channels(guild)
        deferred_ids = self._deferred_call_channels.get(guild.id, set())

        candidates: list[discord.VoiceChannel] = []
        seen: set[int] = set()
        for cid in sorted(deferred_ids):
            vch = guild.get_channel(cid)
            if vch is None or not isinstance(vch, discord.VoiceChannel):
                continue
            if not self._non_bot_members_in_voice(vch):
                continue
            if (guild.id, vch.id) in self._call_sessions:
                continue
            candidates.append(vch)
            seen.add(vch.id)
        for vch in guild.voice_channels:
            if vch.id in seen:
                continue
            if not self._non_bot_members_in_voice(vch):
                continue
            if (guild.id, vch.id) in self._call_sessions:
                continue
            candidates.append(vch)

        if not candidates:
            return

        next_ch = candidates[0]
        try:
            await self._start_call_session(guild, next_ch)
            dq = self._deferred_call_channels.get(guild.id)
            if dq:
                dq.discard(next_ch.id)
                if not dq:
                    self._deferred_call_channels.pop(guild.id, None)
            logger.info(
                "Созвон: запущена отложенная запись для #%s (channel_id=%s) после завершения предыдущей сессии.",
                next_ch.name,
                next_ch.id,
            )
        except Exception:
            logger.exception(
                "Созвон: не удалось запустить отложенную запись для #%s (guild=%s)",
                getattr(next_ch, "name", "?"),
                guild.id,
            )

    async def _resolve_speaker_label(self, guild: discord.Guild, user_id: int) -> str:
        """Лейбл спикера для транскрипта (с тегом), чтобы в саммари можно было пинговать участников."""
        member = guild.get_member(user_id)
        if member is None:
            try:
                member = await guild.fetch_member(user_id)
            except (discord.NotFound, discord.HTTPException):
                member = None
        if member is not None:
            shown = member.display_name
            handle = member.name
            if handle and shown != handle:
                return f"<@{user_id}> {shown} (@{handle})"
            base = shown or handle
            return f"<@{user_id}> {base}" if base else f"<@{user_id}>"
        try:
            user = await self.fetch_user(user_id)
        except (discord.NotFound, discord.HTTPException):
            return f"<@{user_id}>"
        gn = user.global_name
        if gn:
            return f"<@{user_id}> {gn} (@{user.name})"
        return f"<@{user_id}> @{user.name}"

    async def _finalize_call_summary_safe(
        self,
        guild: discord.Guild,
        ch: discord.VoiceChannel,
        session: _CallSession,
        wav_files_by_user: dict[int, Path],
    ) -> None:
        try:
            await self._finalize_and_post_call_summary(guild, ch, session, wav_files_by_user)
        except Exception as exc:
            logger.exception("Саммари созвона: необработанная ошибка (канал #%s)", ch.name)
            try:
                cid = self.settings.calls_summary_channel_id
                if not cid:
                    return
                out_ch = guild.get_channel(cid)
                if out_ch is None or not isinstance(out_ch, discord.TextChannel):
                    return
                err_text = str(exc).replace("`", "'")
                body = (
                    f"{CALLS_HEADER_MARKER}\n\n"
                    f"Созвон в `#{ch.name}` обработан с ошибкой.\n"
                    f"**Причина:** `{err_text[:900]}`"
                )
                if len(body) > DISCORD_MESSAGE_CHAR_LIMIT:
                    body = body[: DISCORD_MESSAGE_CHAR_LIMIT - 1] + "…"
                await out_ch.send(body)
            except Exception:
                logger.exception("Не удалось отправить сообщение об ошибке в канал созвонов")
        finally:
            # Удаляем WAV после транскрипции/саммари (успех или ошибка), чтобы не копить гигабайты.
            self._schedule_call_recordings_cleanup(session.base_dir)
            self._mark_call_recording_dir_finalized(session.base_dir)

    def _schedule_call_recordings_cleanup(self, base_dir: Path) -> None:
        """
        Удаляет папку записи созвона через retention-интервал.

        - CALL_RECORDINGS_RETENTION_MINUTES < 0: не удалять автоматически
        - = 0: удалить сразу
        - > 0: удалить через N минут
        """
        minutes = int(getattr(self.settings, "call_recordings_retention_minutes", 180))
        if minutes < 0:
            return

        async def _cleanup_later() -> None:
            try:
                if minutes > 0:
                    await asyncio.sleep(minutes * 60)
                if base_dir.exists():
                    shutil.rmtree(base_dir, ignore_errors=True)
                    logger.info("Удалена папка записей созвона (retention=%s мин): %s", minutes, base_dir)
            except Exception:
                logger.exception("Не удалось удалить папку записей созвона: %s", base_dir)

        asyncio.create_task(_cleanup_later())

    async def _finalize_and_post_call_summary(
        self,
        guild: discord.Guild,
        ch: discord.VoiceChannel,
        session: _CallSession,
        wav_files_by_user: dict[int, Path],
    ) -> None:
        text_channel_id = self.settings.calls_summary_channel_id
        if not text_channel_id:
            return
        out_ch = guild.get_channel(text_channel_id)
        if out_ch is None or not isinstance(out_ch, discord.TextChannel):
            logger.error("CALLS_SUMMARY_CHANNEL_ID=%s не найден или не текстовый канал.", text_channel_id)
            return

        transcript_lines: list[str] = []
        timed_rows: list[tuple[float, float, str, str]] = []
        n_files = len(wav_files_by_user)
        n_skip_short = n_skip_rms = n_skip_cyrillic = n_skip_read = n_stt_errors = 0
        n_empty_after_api = 0

        if self.settings.stt_provider == "openai":
            if self._openai is None:
                raise RuntimeError("OpenAI клиент не инициализирован (проверь OPENAI_API_KEY).")
            for user_id, path in wav_files_by_user.items():
                try:
                    res = await asyncio.to_thread(self._openai_transcribe_wav_segments, path)
                except Exception:
                    n_stt_errors += 1
                    logger.exception("Ошибка STT для user=%s file=%s", user_id, path)
                    continue
                if res.skip_reason == "short":
                    n_skip_short += 1
                    continue
                if res.skip_reason == "rms":
                    n_skip_rms += 1
                    continue
                if res.skip_reason == "read_error":
                    n_skip_read += 1
                    continue
                if res.skip_reason == "cyrillic":
                    n_skip_cyrillic += 1
                    continue
                if not res.segments:
                    n_empty_after_api += 1
                    continue
                speaker_label = await self._resolve_speaker_label(guild, user_id)
                for start, end, seg_text in res.segments:
                    line = " ".join(seg_text.split())
                    if line:
                        timed_rows.append((start, end, speaker_label, line))

        timed_rows.sort(key=lambda r: (r[0], r[1]))
        transcript_lines = [
            f"[{_format_transcript_hms(start)}] {speaker}: {text}" for start, end, speaker, text in timed_rows
        ]
        transcript_block = "\n".join(transcript_lines).strip()

        if self.settings.stt_provider == "openai" and n_files:
            logger.info(
                "STT созвон: файлов=%s, строк_транскрипта=%s; отброшено: короткая_запись=%s, низкий_RMS=%s, "
                "мало_кириллицы=%s, ошибка_чтения_WAV=%s, пустой_ответ_API=%s, сбой_API=%s",
                n_files,
                len(transcript_lines),
                n_skip_short,
                n_skip_rms,
                n_skip_cyrillic,
                n_skip_read,
                n_empty_after_api,
                n_stt_errors,
            )
        if not transcript_block:
            await out_ch.send(
                f"{CALLS_HEADER_MARKER}\n\nСозвон в `#{ch.name}` завершён, но транскрипт не получился (нет речи/ошибка STT)."
            )
            return

        call_mapping = {
            "__DSB_COMPANY_CONTEXT__": self.settings.company_context,
            "__DSB_VOICE_CHANNEL_NAME__": ch.name,
            "__DSB_VOICE_CHANNEL_ID__": str(ch.id),
            "__DSB_STARTED_AT_UTC__": session.started_at_utc.isoformat(),
            "__DSB_TRANSCRIPT__": transcript_block,
        }
        prompt = _apply_dsb_placeholders(_prompt_call_template, call_mapping).strip()

        try:
            summary = await asyncio.to_thread(self._call_claude, prompt)
        except Exception as exc:
            logger.exception("Claude не смог сделать саммари созвона (канал #%s)", ch.name)
            err_short = str(exc).replace("`", "'")[:500]
            fallback = (
                f"{CALLS_HEADER_MARKER}\n\n"
                f"Канал: `#{ch.name}`\n\n"
                f"**Саммари не сгенерировано** (ошибка API): `{err_short}`\n\n"
                f"**Черновой транскрипт:**\n{transcript_block[:3500]}"
            )
            if len(fallback) > DISCORD_MESSAGE_CHAR_LIMIT:
                fallback = fallback[: DISCORD_MESSAGE_CHAR_LIMIT - 1] + "…"
            await out_ch.send(fallback)
            return

        header = f"{CALLS_HEADER_MARKER}\n\nКанал: `#{ch.name}`\n\n"
        body_limit = DISCORD_MESSAGE_CHAR_LIMIT - len(header)
        chunks = split_summary_text_for_discord(normalize_summary_text(summary), first_chunk_body_limit=body_limit)
        for i, chunk in enumerate(chunks):
            mention_policy = discord.AllowedMentions(everyone=False, roles=False, users=True, replied_user=False)
            await out_ch.send((header if i == 0 else "") + chunk, allowed_mentions=mention_policy)

    def _openai_transcribe_wav_segments(self, path: Path) -> _SttPathResult:
        if self._openai is None:
            raise RuntimeError("OpenAI клиент не инициализирован.")

        stats = _wav_duration_sec_and_rms(path)
        if stats is None:
            logger.warning("STT: не удалось прочитать WAV %s", path)
            return _SttPathResult([], "read_error")
        duration_sec, rms = stats
        if duration_sec < self.settings.openai_stt_min_duration_sec:
            logger.info(
                "STT пропущен (короткая дорожка): %s, %.2f с < %.2f с",
                path.name,
                duration_sec,
                self.settings.openai_stt_min_duration_sec,
            )
            return _SttPathResult([], "short")
        if rms < self.settings.openai_stt_min_rms:
            logger.info(
                "STT пропущен (тишина/шум ниже порога): %s, rms=%.1f < %.1f",
                path.name,
                rms,
                self.settings.openai_stt_min_rms,
            )
            return _SttPathResult([], "rms")

        def _base_kwargs(response_format: str) -> dict:
            kw: dict = {
                "model": self.settings.openai_stt_model,
                "temperature": 0,
                "response_format": response_format,
            }
            if self.settings.openai_stt_language:
                kw["language"] = self.settings.openai_stt_language
            if self.settings.openai_stt_prompt:
                kw["prompt"] = self.settings.openai_stt_prompt
            if self.settings.openai_stt_use_chunking_auto:
                kw["chunking_strategy"] = "auto"
            return kw

        def _is_verbose_json_unsupported(exc: Exception) -> bool:
            msg = str(exc).lower()
            return ("response_format" in msg) and ("verbose_json" in msg) and ("not compatible" in msg or "unsupported" in msg)

        # Если WAV слишком большой — режем на куски и транскрибируем по частям.
        # Это надёжнее, чем надеяться на chunking_strategy на стороне API.
        try:
            max_bytes = int(getattr(self.settings, "openai_stt_max_audio_bytes", OPENAI_AUDIO_MAX_BYTES_DEFAULT))
        except Exception:
            max_bytes = OPENAI_AUDIO_MAX_BYTES_DEFAULT
        try:
            size = path.stat().st_size
        except Exception:
            size = 0

        # Для надёжности и хронологии режем на небольшие последовательные чанки.
        # Даже если файл небольшой, это помогает не упираться в лимиты и не терять контекст на стыках.
        chunk_sec = float(getattr(self.settings, "openai_stt_chunk_seconds", 120.0) or 0.0)
        overlap_sec = float(getattr(self.settings, "openai_stt_chunk_overlap_seconds", 1.0) or 0.0)
        if (max_bytes > 0 and size and size > max_bytes) or chunk_sec > 0:
            parts = _split_wav_to_temp_chunks_timeboxed(
                path,
                max_bytes=max_bytes if max_bytes > 0 else OPENAI_AUDIO_MAX_BYTES_DEFAULT,
                chunk_seconds=chunk_sec if chunk_sec > 0 else 999999.0,
                overlap_seconds=overlap_sec,
            )
            if not parts:
                logger.warning("STT: не удалось нарезать большой WAV, попробую как есть: %s", path)
            else:
                logger.info(
                    "STT: режу WAV на %s частей (chunk=%.1fs overlap=%.1fs max_bytes=%s): %s",
                    len(parts),
                    chunk_sec,
                    overlap_sec,
                    max_bytes,
                    path.name,
                )
                merged: list[tuple[float, float, str]] = []
                for chunk_path, start_sec, end_sec in parts:
                    with open(chunk_path, "rb") as f:
                        # Для совместимости используем response_format=text (таймкодов может не быть).
                        tr_piece = self._openai.audio.transcriptions.create(**{**_base_kwargs("text"), "file": f})
                    text_piece = tr_piece if isinstance(tr_piece, str) else (getattr(tr_piece, "text", None) or "")
                    text_piece = " ".join(str(text_piece).split()).strip()
                    if text_piece:
                        merged.append((start_sec, end_sec, text_piece))
                # Мусор с диска можно не чистить немедленно: удалится retention'ом вместе с base_dir.
                return _SttPathResult(merged)

        tr: object

        with open(path, "rb") as f:

            def _req(kw: dict) -> object:
                kw = {**kw, "file": f}
                return self._openai.audio.transcriptions.create(**kw)

            try:
                tr = _req(_base_kwargs("verbose_json"))
            except Exception as first_exc:
                if OpenAIBadRequestError is None or not isinstance(first_exc, OpenAIBadRequestError):
                    raise
                if _is_verbose_json_unsupported(first_exc):
                    # Некоторые варианты transcribe-моделей не умеют verbose_json. Переходим на json/text.
                    logger.warning("STT: модель не поддерживает verbose_json, переключаюсь на json/text: %s", first_exc)
                    f.seek(0)
                    try:
                        tr = _req(_base_kwargs("json"))
                    except Exception as json_exc:
                        if OpenAIBadRequestError is None or not isinstance(json_exc, OpenAIBadRequestError):
                            raise
                        logger.warning("STT повтор с response_format=text: %s", json_exc)
                        f.seek(0)
                        tr = _req(_base_kwargs("text"))
                else:
                    # Частая причина 400 — chunking_strategy для части моделей; пробуем без него, затем деградируем формат.
                    logger.warning("STT повтор без chunking_strategy (verbose_json): %s", first_exc)
                    f.seek(0)
                    kw2 = _base_kwargs("verbose_json")
                    kw2.pop("chunking_strategy", None)
                    try:
                        tr = _req(kw2)
                    except Exception as second_exc:
                        if OpenAIBadRequestError is None or not isinstance(second_exc, OpenAIBadRequestError):
                            raise
                        logger.warning("STT повтор с response_format=json: %s", second_exc)
                        f.seek(0)
                        kw3 = _base_kwargs("json")
                        kw3.pop("chunking_strategy", None)
                        try:
                            tr = _req(kw3)
                        except Exception as third_exc:
                            if OpenAIBadRequestError is None or not isinstance(third_exc, OpenAIBadRequestError):
                                raise
                            logger.warning("STT повтор с response_format=text: %s", third_exc)
                            f.seek(0)
                            kw4 = _base_kwargs("text")
                            kw4.pop("chunking_strategy", None)
                            tr = _req(kw4)

        segments = _segments_from_openai_verbose(tr, duration_sec)
        full_text = " ".join(s[2] for s in segments).strip()
        if not full_text:
            if isinstance(tr, str):
                full_text = tr.strip()
            elif isinstance(tr, dict):
                full_text = (tr.get("text") or "").strip()
            else:
                full_text = (getattr(tr, "text", None) or "").strip()
        if not segments and full_text:
            # При response_format=json/text таймкодов может не быть — делаем один сегмент на всю дорожку.
            segments = [(0.0, float(duration_sec), full_text)]

        lang = self.settings.openai_stt_language.lower()
        if (
            lang == "ru"
            and self.settings.openai_stt_min_cyrillic_ratio > 0
            and len(full_text) > 120
        ):
            ratio = _cyrillic_letter_ratio(full_text)
            if ratio < self.settings.openai_stt_min_cyrillic_ratio:
                logger.warning(
                    "STT отброшен как подозрительный (мало кириллицы для ru): ratio=%.3f, len=%s, файл=%s",
                    ratio,
                    len(full_text),
                    path.name,
                )
                return _SttPathResult([], "cyrillic")

        return _SttPathResult(segments)

    async def _fetch_previous_summaries_block(self, guild: discord.Guild) -> str:
        """Сообщения бота в канале саммари без ограничения по суткам (для непрерывности контекста)."""
        if self.user is None:
            return ""

        channel = guild.get_channel(self.settings.summary_channel_id)
        if channel is None or not isinstance(channel, discord.TextChannel):
            return ""

        if not channel.permissions_for(guild.me).read_message_history:
            logger.warning("Нет Read Message History в канале саммари — предыдущие саммари не подтянуты.")
            return ""

        bot_id = self.user.id
        collected: List[discord.Message] = []
        try:
            async for msg in channel.history(limit=self.settings.previous_summaries_fetch_limit):
                if msg.author.id != bot_id:
                    continue
                if not msg.content.strip():
                    continue
                collected.append(msg)
        except discord.Forbidden:
            logger.warning("Нет доступа к истории канала саммари.")
            return ""
        except Exception:
            logger.exception("Ошибка чтения канала саммари для контекста.")
            return ""

        if not collected:
            return ""

        collected.sort(key=lambda m: m.created_at)
        parts: List[str] = []
        for msg in collected:
            parts.append(msg.content.strip())

        block = "\n\n---\n\n".join(parts)
        if len(block) > self.settings.previous_summaries_max_chars:
            block = block[-self.settings.previous_summaries_max_chars :]
            block = "[…старые саммари обрезаны по лимиту]\n\n" + block

        return block

    async def _fetch_calls_summaries_block(self, guild: discord.Guild, start_time: datetime) -> str:
        """Саммари созвонов за период из канала CALLS_SUMMARY_CHANNEL_ID (только сообщения бота)."""
        if not self.settings.calls_summary_channel_id:
            return ""
        if self.user is None:
            return ""

        ch = guild.get_channel(self.settings.calls_summary_channel_id)
        if ch is None or not isinstance(ch, discord.TextChannel):
            return ""
        if not ch.permissions_for(guild.me).read_message_history:
            return ""

        bot_id = self.user.id
        collected: List[str] = []
        try:
            async for msg in ch.history(limit=200, after=start_time):
                if msg.author.id != bot_id:
                    continue
                txt = (msg.content or "").strip()
                if not txt:
                    continue
                collected.append(txt)
        except discord.Forbidden:
            return ""
        except Exception:
            logger.exception("Ошибка чтения канала саммари созвонов.")
            return ""

        if not collected:
            return ""
        return "\n\n---\n\n".join(collected)

    async def _fetch_channel_messages_for_summary(
        self,
        channel: discord.TextChannel,
        start_time: datetime,
    ) -> List[discord.Message]:
        """
        Сообщения за период для саммари. Повтор при 502/503/504 — ночью Discord API иногда отвечает 503.
        """
        max_attempts = 4
        for attempt in range(max_attempts):
            try:
                messages: List[discord.Message] = []
                async for msg in channel.history(limit=self.settings.message_limit, after=start_time):
                    if msg.author.bot:
                        continue
                    content = msg.content.strip()
                    if not content:
                        continue
                    messages.append(msg)
                return messages
            except discord.Forbidden:
                raise
            except discord.HTTPException as e:
                st = getattr(e, "status", None)
                if st in (502, 503, 504) and attempt + 1 < max_attempts:
                    wait = min(45.0, 4.0 * (2**attempt))
                    logger.warning(
                        "Временная ошибка Discord API (%s) при чтении #%s, попытка %s/%s, пауза %.0fs",
                        st,
                        channel.name,
                        attempt + 1,
                        max_attempts,
                        wait,
                    )
                    await asyncio.sleep(wait)
                    continue
                raise

    async def build_daily_summary(self, guild: discord.Guild | None) -> str:
        if guild is None:
            return "Не удалось определить сервер (guild)."

        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(hours=self.settings.lookback_hours)

        previous_summaries = await self._fetch_previous_summaries_block(guild)
        calls_summaries = await self._fetch_calls_summaries_block(guild, start_time)

        channel_slices: List[str] = []
        total_messages = 0
        channels_processed = 0

        for channel in guild.text_channels:
            if channel.id == self.settings.summary_channel_id:
                continue
            if (
                self.settings.calls_summary_channel_id is not None
                and channel.id == self.settings.calls_summary_channel_id
            ):
                continue
            if channel.name.lower() in self.settings.excluded_summary_channel_names:
                continue
            if not channel.permissions_for(guild.me).view_channel:
                continue
            if not channel.permissions_for(guild.me).read_message_history:
                continue

            try:
                messages = await self._fetch_channel_messages_for_summary(channel, start_time)
                if not messages:
                    continue

                channels_processed += 1
                total_messages += len(messages)
                channel_slices.append(
                    self._format_channel_messages(
                        channel,
                        messages,
                        self.settings.max_channel_chars,
                        guild.id,
                    )
                )

            except discord.Forbidden:
                logger.warning("Нет доступа к каналу %s", channel.name)
            except Exception:
                logger.exception("Ошибка чтения канала %s", channel.name)

        if not channel_slices:
            return "За выбранный период не найдено сообщений для саммари."

        payload = "\n\n".join(channel_slices)
        if len(payload) > self.settings.max_input_chars:
            payload = payload[: self.settings.max_input_chars]
            payload += "\n\n[ОБРЕЗАНО: достигнут лимит входного контекста]"

        prompt = self._build_prompt(
            guild.id,
            start_time,
            end_time,
            total_messages,
            channels_processed,
            payload,
            previous_summaries,
            calls_summaries,
        )

        summary = await asyncio.to_thread(self._call_claude, prompt)
        return summary

    def _format_channel_messages(
        self,
        channel: discord.TextChannel,
        messages: List[discord.Message],
        max_chars: int,
        guild_id: int,
    ) -> str:
        lines = [
            f"=== CHANNEL #{channel.name} c={channel.id} g={guild_id} ===",
            "Ссылка на сообщение (jump URL): https://discord.com/channels/GUILD_ID/CHANNEL_ID/MESSAGE_ID — GUILD_ID из g=, CHANNEL_ID из c=, MESSAGE_ID из m= строки. Тег автора: <@ID> где ID = число из a=.",
        ]
        for msg in messages:
            ts = msg.created_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            author = msg.author.display_name
            text = msg.content.replace("\n", " ").strip()
            lines.append(f"[m={msg.id} a={msg.author.id}] {ts} {author}: {text}")
        lines.append("=== END CHANNEL ===")
        block = "\n".join(lines)
        if len(block) > max_chars:
            block = block[:max_chars] + "\n[ОБРЕЗАНО: слишком много сообщений в канале]"
        return block

    def _build_prompt(
        self,
        guild_id: int,
        start_time: datetime,
        end_time: datetime,
        total_messages: int,
        channels_processed: int,
        payload: str,
        previous_summaries: str,
        calls_summaries: str,
    ) -> str:
        prev_block = ""
        if previous_summaries.strip():
            prev_block = f"""
Ниже — архив предыдущих ежедневных саммари из канала summaries (без ограничения сутками).
Используй их, чтобы понимать непрерывность процессов, открытые темы и контекст команды. Не дублируй дословно старые формулировки — опирайся на факты и развитие тем.

--- ПРЕДЫДУЩИЕ САММАРИ ---
{previous_summaries}
--- КОНЕЦ АРХИВА ---
"""

        calls_block = ""
        if calls_summaries.strip():
            calls_block = f"""
Ниже — итоги созвонов за период. Используй их как источник фактов наравне с текстовыми каналами: решения и договорённости из созвонов включай в «Обзор дня», а конкретные экшены — в соответствующие статусные блоки (завершено / в работе / требуют внимания). НЕ выделяй созвоны в отдельный раздел.

--- ИТОГИ СОЗВОНОВ ---
{calls_summaries}
--- КОНЕЦ ИТОГОВ СОЗВОНОВ ---
"""

        mapping = {
            "__DSB_COMPANY_CONTEXT__": self.settings.company_context,
            "__DSB_PREV_BLOCK__": prev_block,
            "__DSB_CALLS_BLOCK__": calls_block,
            "__DSB_START_TIME__": start_time.isoformat(),
            "__DSB_END_TIME__": end_time.isoformat(),
            "__DSB_CHANNELS_PROCESSED__": str(channels_processed),
            "__DSB_TOTAL_MESSAGES__": str(total_messages),
            "__DSB_PAYLOAD__": payload,
        }
        return _apply_dsb_placeholders(_prompt_daily_template, mapping).strip()

    def _call_claude(self, prompt: str) -> str:
        max_retries = 8
        base_delay = 2.0

        for attempt in range(max_retries + 1):
            try:
                response = self.anthropic.messages.create(
                    model=self.settings.model_name,
                    max_tokens=7000,
                    temperature=0.2,
                    messages=[{"role": "user", "content": prompt}],
                )
            except BadRequestError as exc:
                text = str(exc)
                if "credit balance is too low" in text.lower():
                    raise RuntimeError(
                        "Недостаточно средств на Anthropic API. Откройте Plans & Billing и пополните баланс."
                    ) from exc
                raise RuntimeError(f"Anthropic вернул ошибку запроса: {exc}") from exc
            except APIStatusError as exc:
                code = getattr(exc, "status_code", None)
                if code in (429, 503, 529) and attempt < max_retries:
                    wait = min(90.0, base_delay * (2**attempt))
                    logger.warning(
                        "Anthropic временно недоступен (%s), повтор через %.1f с (попытка %s/%s)",
                        code,
                        wait,
                        attempt + 1,
                        max_retries,
                    )
                    time.sleep(wait)
                    continue
                raise RuntimeError(f"Ошибка Anthropic API: {exc}") from exc
            except AnthropicError as exc:
                raise RuntimeError(f"Ошибка Anthropic API: {exc}") from exc

            chunks = []
            for block in response.content:
                text = getattr(block, "text", "")
                if text:
                    chunks.append(text)
            return "\n".join(chunks).strip() or "Не удалось получить текст саммари от модели."

        raise RuntimeError("Anthropic: исчерпаны повторы запроса.")

    async def send_summary(self, summary_text: str) -> None:
        channel = self.get_channel(self.settings.summary_channel_id)
        if channel is None:
            logger.error("Канал summary не найден: %s", self.settings.summary_channel_id)
            return

        if not isinstance(channel, discord.TextChannel):
            logger.error("SUMMARY_CHANNEL_ID указывает не на текстовый канал.")
            return

        # Discord: максимум 2000 символов на сообщение; первый пост включает заголовок.
        # Режем так, чтобы не обрывать http(s) ссылки и теги <@...> / <#...>.
        mention_policy = discord.AllowedMentions(everyone=False, roles=False, users=True, replied_user=False)
        header_prefix = f"{SUMMARY_HEADER_MARKER}\n\n"
        summary_text = normalize_summary_text(summary_text)
        first_body_limit = DISCORD_MESSAGE_CHAR_LIMIT - len(header_prefix)
        if first_body_limit < 256:
            logger.warning(
                "Префикс саммари длинный (%s симв.), для тела первого сообщения остаётся мало места.",
                len(header_prefix),
            )
            first_body_limit = max(100, first_body_limit)

        chunks = split_summary_text_for_discord(
            summary_text,
            first_chunk_body_limit=first_body_limit,
            continuation_limit=DISCORD_MESSAGE_CHAR_LIMIT,
        )
        for i, chunk in enumerate(chunks):
            prefix = header_prefix if i == 0 else ""
            await channel.send(prefix + chunk, allowed_mentions=mention_policy)


def main() -> None:
    init_prompts()
    settings = Settings.from_env()
    if settings.calls_enabled:
        _install_voice_recv_dave_decrypt_patch()
        _install_voice_recv_decode_patch()
    bot = DailySummaryBot(settings)
    bot.run(settings.discord_token)


if __name__ == "__main__":
    main()

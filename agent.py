import os
import re
import sys
import io
import time
import uuid
import asyncio
import logging
import shutil
import unicodedata
import aiohttp
import json as _json
import random
from dotenv import load_dotenv
from loguru import logger

from pipecat.frames.frames import (
    TextFrame, TranscriptionFrame, TTSSpeakFrame,
    TTSStartedFrame, TTSStoppedFrame, TTSAudioRawFrame,
    BotStartedSpeakingFrame, BotStoppedSpeakingFrame,
    AudioRawFrame, UserStartedSpeakingFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask

# ── Duplicate greeting guard ──────────────────────────────────────────────────
LAST_GREETING_TIME = 0

from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.tts_service import TTSService
from pipecat.services.settings import TTSSettings
from pipecat.services.groq.stt import GroqSTTService
from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.processors.audio.vad_processor import VADProcessor
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams

logging.getLogger("aiortc.codecs.vpx").setLevel(logging.CRITICAL)
logging.getLogger("pipecat.services.settings").setLevel(logging.CRITICAL)

load_dotenv(override=True)

# ══════════════════════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════════════════════

# Sara ka main conversation webhook
N8N_WEBHOOK_URL = "https://ai.imchospital.com.pk/webhook/sara-doctor"

# Transcript extract + IMC form save karne ka webhook
INTAKE_WEBHOOK_URL = "https://ai.imchospital.com.pk/webhook/sara-intake-extract"

# Patient ka naam — .env mein TESTING_PATIENT_NAME set karo
TESTING_PATIENT_NAME = os.getenv("TESTING_PATIENT_NAME", "مریض")

# Patient ka ID — .env mein PATIENT_ID set karo, default 1487
PATIENT_ID = int(os.getenv("PATIENT_ID", "1487"))

# ── TTS settings ───────────────────────────────────────────────────────────────
USE_EDGE_TTS     = True
OPENAI_TTS_VOICE = "nova"
OPENAI_TTS_MODEL = "tts-1"
OPENAI_TTS_SPEED = float(os.getenv("OPENAI_TTS_SPEED", "0.85"))
EDGE_TTS_VOICE   = "ur-PK-UzmaNeural"
EDGE_TTS_RATE    = os.getenv("EDGE_TTS_RATE", "-15%")


# ══════════════════════════════════════════════════════════════════════════════
# WHISPER BIAS PROMPT
# ══════════════════════════════════════════════════════════════════════════════
WHISPER_PROMPT = "آئی ایم سی لاہور ہسپتال میں مریض اور ڈاکٹر کے درمیان طبی گفتگو۔"

WHISPER_ECHO_KEYWORDS = [
    "اردو طبی گفتگو", "اردو طبی", "طبی گفتگو",
    "دیگر", "گفتگو", "طبی", "اردو",
]

URDU_DIGIT_WORDS = {
    "زیرو","جیرو","ون","ایک","ایکا","ٹو","ڈو","تھری","فور","فائیو","سکس","سیون",
    "ایٹ","آٹھ","نائن","ٹین","الیون","ٹویلو","ٹونٹی","تھرٹی","فورٹی","فِفٹی",
    "فِفٹین","سکسٹی","سیونٹی","ایٹی","نائنٹی","ہنڈرڈ",
    "صفر","دو","تین","چار","پانچ","چھ","چھے","سات","نو","دس",
    "گیارہ","بارہ","تیرہ","چودہ","پندرہ","بیس","تیس","چالیس","پچاس","ساٹھ",
    "ستر","اسی","نوے","سو","ہزار","پچہتر","ستائیس","پوائنٹ","سیفر",
    "چے","چہ","اکیس","بائیس","تئیس","سوا",
}

BAD_PATTERNS = [
    "موسیقی","اللہ اللہ","اللہ امین","صلی اللہ","اللہ علیہ وسلم",
    "ساتھ ساتھ ساتھ","نہیں نہیں نہیں","serv","Aggieux","alterت",
    "beautiful","قمیت","سبسکرائب","شکریہ بہت بہت","ویڈیو",
]

PAIN_WORDS = {
    "درد","دارد","دردا","داردا","در دہا","در دردا","در درد",
    "کمردرد","سردرد","پیٹ درد","سینہ درد","جوڑوں کا درد",
}

SHORT_CONFIRM_WHITELIST = {
    "یس","ہاں","نہیں","جی","ہم","بس","اوک","اوکے","نہ","ہاں۔","نہیں۔","جی۔",
    "ہاں جی","جی جی","ٹھیک","نہیں ہے","کیا","کیا؟","سمجھاگی","سمجھ گئی","سمجھ گیا",
    "nahi","nahin","nahim","nai","naheen","na","nah","nahi.","nahin.","nahim.","na.",
    "han","haan","ji","jee","han.","haan.","ji.","han ji","haan ji","acha","achha","theek","bilkul",
    "g","G","gi","Gi","gigi","Gigi","gg","GG","g g","G G",
    "haji","Haji","ha ji","Ha ji","haanji","Haanji",
}

GARBAGE_CLARIFICATIONS = [
    "معاف کیجیے، دوبارہ بتائیے؟",
    "آواز صاف نہیں آئی، دوبارہ بتائیے؟",
    "ذرا واضح بتائیے۔",
    "معاف کیجیے، سمجھ نہیں آیا، ایک بار پھر بتائیے؟",
]

COMMON_URDU_BYPASS = {
    "درد":"dard (pain)","دارد":"dard (pain)","در دہا":"dard (pain)",
    "در دردا":"dard (pain)","در درد":"dard (pain)","دردا":"dard (pain)",
    "داردا":"dard (pain)","کمردرد":"kamar dard (back pain)",
    "سردرد":"sar dard (headache)","پیٹ درد":"pet dard (stomach pain)",
    "سینہ درد":"seena dard (chest pain)","جوڑوں کا درد":"joron ka dard (joint pain)",
    "انتلمی":"UNCLEAR","چے":"6","چہ":"6","سیفر":"0",
    "نہیں":"nahi","نہیں۔":"nahi","ہاں":"haan","ہاں۔":"haan",
    "جی":"ji","جی۔":"ji","نہیں ہے":"nahi hai","نہیں ہے۔":"nahi hai",
    "ہاں جی":"haan ji","ہاں جی۔":"haan ji","جی جی":"ji ji","جی جی۔":"ji ji",
    "ٹھیک ہے":"theek hai","ٹھیک ہے۔":"theek hai",
    "پتا نہیں":"pata nahi","پتا نہیں۔":"pata nahi",
    "نہیں معلوم":"nahi maloom","کچھ نہیں":"kuch nahi","کچھ نہیں۔":"kuch nahi",
    "کچھ بھی نہیں":"kuch bhi nahi","کچھ بھی نہیں۔":"kuch bhi nahi",
    "شکریہ":"shukriya","کیا":"kya?","کیا؟":"kya?",
    "سمجھاگی":"samajh gayi","سمجھ گئی":"samajh gayi",
    "سمجھ گیا":"samajh gaya","سمجھ گیا۔":"samajh gaya",
    "شوگر":"sugar","شوگر۔":"sugar","استھما":"asthma",
    "دمہ":"asthma (dama)","دما":"asthma (dama)",
    "سانس کی بیماری":"asthma/respiratory disease","سانس پھولنا":"shortness of breath",
    "ٹی بی":"TB (tuberculosis)","یرقان":"jaundice (yarqan)",
    "زکام":"cold/flu (zukam)","بخار":"bukhar (fever)","کھانسی":"khansi (cough)",
    "بی پی":"BP","بی پی۔":"BP","بلڈ پریشر":"blood pressure",
    "دل کی بیماری":"dil ki bimari (heart disease)",
    "صحیح ہے":"sahi hai","صحیح ہے۔":"sahi hai","بالکل":"bilkul","بالکل۔":"bilkul",
    "میں نہیں ہوں":"mai nahi hoon","میرا نام نہیں":"mera naam nahi",
    "yes":"yes","no":"no","ok":"ok","okay":"ok","same":"same","right":"right","sure":"sure",
    "nahin":"nahi (no)","nahim":"nahi (no)","Nahin":"nahi (no)","Nahim":"nahi (no)",
    "nahin.":"nahi (no)","nahim.":"nahi (no)","Nahin.":"nahi (no)","Nahim.":"nahi (no)",
    "han":"haan (yes)","Han":"haan (yes)","han.":"haan (yes)","jee":"ji (yes)",
    "acha":"acha (okay/yes)","achha":"acha (okay/yes)",
    "g":"ji","gi":"ji","gigi":"ji ji","gg":"ji ji","g g":"ji ji",
    "haji":"haan ji","ha ji":"haan ji","haanji":"haan ji",
}

QUICK_RESPONSES = {
    "ہاں","ہاں۔","نہیں","نہیں۔","جی","جی۔","جی جی","جی جی۔","ہاں جی","ٹھیک ہے",
    "بالکل","صحیح ہے","شکریہ","کیا","کیا؟","سمجھاگی","سمجھ گئی","سمجھ گیا",
    "yes","no","ok","okay","same","right","sure",
    "g","gi","gigi","gg","g g","haji","ha ji","haanji",
}

EMERGENCY_KEYWORDS = [
    "seena dard","seene mein dard","seene me dard","seene ka dard",
    "seenay mein dard","seenay me dard","chest pain","chest mein dard",
    "dil mein dard","dil me dard","dil ka dard","dil dard","dil ki dard","dil mein takleef",
    "haath mein bhi dard","baen haath mein bhi dard","baazu mein dard ja raha",
    "jabrhe mein dard ja raha","jaw pain",
    "saans nahi aa rahi","saans nahi a rahi","saans ruk","saans bandh",
    "saans band ho rahi","saans nahi le pa raha","dam ghut","saans bohot mushkil",
    "mooh terha","muh terha","mooh ek taraf","muh ek taraf",
    "chehra ek taraf","aadha chehra sun","aadha jism sun",
    "zaban larkharahat","zaban larkhara","zubaan larkhara",
    "baat nahi ho rahi","bol nahi pa raha",
    "khoon ki ulti","khoon aa raha bohot","khoon nahi ruk",
    "behosh ho","behoshi","ghash aa raha",
    "khudkushi","marna chahta","marna chahti","khud ko maar","zindagi khatam karna",
    "سینے میں درد","سینہ درد","چھاتی میں درد","دل میں درد","دل کا درد","دل میں تکلیف",
    "بائیں ہاتھ میں درد","بازو میں درد","جبڑے میں درد",
    "سانس نہیں آ رہی","سانس بند","سانس رک","دم گھٹ","سانس بہت مشکل",
    "منہ ٹیڑھا","چہرہ ایک طرف","آدھا جسم سن","زبان لڑکھڑا",
    "بات نہیں ہو رہی","بول نہیں پا",
    "خون کی الٹی","خون نہیں رک","بے ہوش","غش آ رہا",
    "خودکشی","مرنا چاہتا","مرنا چاہتی",
]

EMERGENCY_REPLY = (
    "یہ ایمرجنسی لگ رہی ہے۔ فوراً 1122 پر کال کیجیے "
    "یا کسی قریبی ہسپتال کی ایمرجنسی میں جائیے۔ "
    "اپنا خیال رکھیے گا۔"
)


def is_emergency(text: str) -> bool:
    if not text:
        return False
    t = text.lower()
    return any(kw in t for kw in EMERGENCY_KEYWORDS)


# ══════════════════════════════════════════════════════════════════════════════
# HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def is_prompt_echo(text: str) -> bool:
    return any(kw in text for kw in WHISPER_ECHO_KEYWORDS)


def is_garbage(text: str) -> bool:
    ts = text.strip()
    if len(ts.split()) == 1 and ts.replace(" ","").isalpha() and len(ts) >= 3:
        return False
    if ts in SHORT_CONFIRM_WHITELIST:
        return False
    if text.replace(" ","").replace(".","").replace(",","").isdigit():
        return False
    if any(pw in ts for pw in PAIN_WORDS):
        return False

    LATIN_WL = {
        "yes","no","ok","okay","haan","han","hanji","nahi","nai","nahin","nahim",
        "naheen","nah","na","jee","acha","achha","theek","bilkul","ji","thik","sahi",
        "correct","right","true","yep","yeah","nope","bp","tb","sugar","asthma","dama",
        "diabetes","hypertension","jaundice","yarqan","fever","bukhar","dard","pain",
        "headache","migraine","cough","khansi","zukam","infection","kilo","thyroid",
        "cholesterol","arthritis","surgery","operation","hai","kuch","koi","mera","mai",
        "main","aap","ka","ki","shukriya","thanks","samajh","gayi","gaya","patient",
        "id","number","pata","maloom","nai","naheen","kabhi","pehle","insulin","dawai",
        "dawa","anxiety","depression",
    }
    tl = ts.lower()
    tw = re.findall(r"[a-zA-Z]+", tl)
    if 0 < len(tw) <= 8 and any(w in LATIN_WL for w in tw):
        return False

    ROMANCE = {
        "un","una","uno","il","la","lo","gli","del","della","el","los","las","que",
        "para","por","muy","esto","esta","do","da","dos","das","le","les","des","non","ma","voy","soy",
    }
    has_arabic = any("\u0600" <= ch <= "\u06FF" for ch in text)
    if not has_arabic and any(w in ROMANCE for w in tw):
        return True

    has_weird = any(
        "\u0400" <= ch <= "\u04FF" or "\u3130" <= ch <= "\u318F" or
        "\uac00" <= ch <= "\ud7a3" or "\u4e00" <= ch <= "\u9fff"
        for ch in text
    )
    sw = text.replace("،"," ").replace("۔"," ").split()
    if 1 <= len(sw) <= 4 and any(w in URDU_DIGIT_WORDS for w in sw):
        return False
    if has_weird:
        return True
    if is_prompt_echo(text):
        return True
    if text.replace(" ","").replace(".","").replace(",","").isdigit():
        return False
    if sw and all(w in URDU_DIGIT_WORDS for w in sw):
        return False
    if len(text) < 3:
        return True
    for p in BAD_PATTERNS:
        if p in text:
            return True

    ALLOWED = {"LATIN","ARABIC","COMMON","INHERITED"}
    foreign = total = 0
    for ch in text:
        if ch.isalpha():
            total += 1
            if unicodedata.name(ch,"").split(" ")[0] not in ALLOWED:
                foreign += 1
    if total > 0 and foreign / total > 0.15:
        return True

    words = text.split()
    if len(words) >= 8:
        for n in (3,4):
            seen = set()
            for i in range(len(words)-n+1):
                g = tuple(words[i:i+n])
                if g in seen:
                    return True
                seen.add(g)
    if len(words) > 8 and len(set(words)) / len(words) < 0.55:
        return True
    return False


def clean_for_tts(text: str) -> str:
    text = text.replace("—","، ").replace("–","، ")
    return re.sub(r"\s+"," ",text).strip()


# ══════════════════════════════════════════════════════════════════════════════
# TTS — OpenAI
# ══════════════════════════════════════════════════════════════════════════════

class OpenAITTS(TTSService):
    SAMPLE_RATE = 24000
    def __init__(self, voice=OPENAI_TTS_VOICE, model=OPENAI_TTS_MODEL, **kwargs):
        super().__init__(
            sample_rate=self.SAMPLE_RATE,
            settings=TTSSettings(model=model, voice=voice, language=None),
            **kwargs
        )
        self._voice = voice
        self._model = model
        self._api_key = os.getenv("OPENAI_API_KEY", "")
        self._session = None

    def can_generate_metrics(self): return True

    async def _get_session(self):
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, keepalive_timeout=300),
                headers={"Authorization": f"Bearer {self._api_key}", "Content-Type": "application/json"})
        return self._session

    async def prewarm(self):
        try:
            s = await self._get_session()
            async with s.post("https://api.openai.com/v1/audio/speech",
                json={"model": self._model, "input": "ok", "voice": self._voice,
                      "response_format": "pcm", "speed": OPENAI_TTS_SPEED},
                timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status == 200:
                    async for _ in r.content.iter_chunked(4096): pass
            logger.info("OpenAITTS: prewarmed")
        except Exception as e:
            logger.warning(f"OpenAITTS prewarm: {e}")

    async def _stream_pcm(self, text):
        s = await self._get_session()
        async with s.post("https://api.openai.com/v1/audio/speech",
            json={"model": self._model, "input": text, "voice": self._voice,
                  "response_format": "pcm", "speed": OPENAI_TTS_SPEED},
            timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status != 200:
                raise Exception(f"OpenAI TTS {resp.status}: {await resp.text()}")
            async for chunk in resp.content.iter_chunked(4096):
                yield chunk

    async def run_tts(self, text, *a, **kw):
        text = clean_for_tts(text)
        if not text: return
        yield TTSStartedFrame()
        try:
            await self.start_ttfb_metrics()
            first = True
            async for pcm in self._stream_pcm(text):
                if first: await self.stop_ttfb_metrics(); first = False
                yield TTSAudioRawFrame(audio=pcm, sample_rate=self.SAMPLE_RATE, num_channels=1)
        except Exception as e:
            logger.error(f"OpenAITTS: {e}")
        finally:
            yield TTSStoppedFrame()


# ══════════════════════════════════════════════════════════════════════════════
# TTS — Edge (Urdu)
# ══════════════════════════════════════════════════════════════════════════════
_FFMPEG_OK = None

def _check_ffmpeg():
    global _FFMPEG_OK
    if _FFMPEG_OK is None:
        _FFMPEG_OK = shutil.which("ffmpeg") is not None
    return _FFMPEG_OK


class EdgeUrduTTS(TTSService):
    SAMPLE_RATE = 24000

    def __init__(self, voice=EDGE_TTS_VOICE, **kwargs):
        super().__init__(
            sample_rate=self.SAMPLE_RATE,
            settings=TTSSettings(model="edge-tts", voice=voice, language="ur"),
            **kwargs
        )
        self._voice = voice
        self._use_ffmpeg = _check_ffmpeg()

    def can_generate_metrics(self): return True

    async def prewarm(self):
        try:
            import edge_tts
            loop = asyncio.get_event_loop()
            c = edge_tts.Communicate("ٹھیک", self._voice, rate=EDGE_TTS_RATE)
            mp3 = b""
            async for chunk in c.stream():
                if chunk["type"] == "audio": mp3 += chunk["data"]
            if mp3:
                fn = self._decode_pydub if self._use_ffmpeg else self._decode_soundfile
                await loop.run_in_executor(None, fn, mp3)
            logger.info("EdgeUrduTTS: prewarmed")
        except Exception as e:
            logger.warning(f"EdgeUrduTTS prewarm: {e}")

    async def _generate_pcm(self, text):
        import edge_tts
        c = edge_tts.Communicate(text, self._voice, rate=EDGE_TTS_RATE)
        mp3 = b""
        async for chunk in c.stream():
            if chunk["type"] == "audio": mp3 += chunk["data"]
        if not mp3: return b""
        loop = asyncio.get_event_loop()
        fn = self._decode_pydub if self._use_ffmpeg else self._decode_soundfile
        return await loop.run_in_executor(None, fn, mp3)

    def _decode_pydub(self, mp3):
        from pydub import AudioSegment
        return AudioSegment.from_file(io.BytesIO(mp3), format="mp3").set_frame_rate(
            self.SAMPLE_RATE).set_channels(1).set_sample_width(2).raw_data

    def _decode_soundfile(self, mp3):
        import soundfile as sf, numpy as np
        data, sr = sf.read(io.BytesIO(mp3), dtype="float32", always_2d=False)
        if data.ndim > 1: data = data.mean(axis=1)
        if sr != self.SAMPLE_RATE:
            data = np.interp(
                np.linspace(0, len(data) - 1, int(len(data) / sr * self.SAMPLE_RATE)),
                np.arange(len(data)), data)
        return (np.clip(data, -1., 1.) * 32767).astype(np.int16).tobytes()

    async def run_tts(self, text, *a, **kw):
        text = clean_for_tts(text)
        if not text: return
        yield TTSStartedFrame()
        try:
            await self.start_ttfb_metrics()
            pcm = await self._generate_pcm(text)
            await self.stop_ttfb_metrics()
            for i in range(0, len(pcm), 9600):
                yield TTSAudioRawFrame(audio=pcm[i:i+9600], sample_rate=self.SAMPLE_RATE, num_channels=1)
        except Exception as e:
            logger.error(f"EdgeUrduTTS: {e}")
        finally:
            yield TTSStoppedFrame()


# ══════════════════════════════════════════════════════════════════════════════
# DR. SARA AGENT
# ══════════════════════════════════════════════════════════════════════════════

class DrSaraAgent(FrameProcessor):
    DEBOUNCE_SECS           = 0.4
    MIN_CHARS               = 2
    MERGE_WINDOW_SECS       = 2.0
    RECENT_TRANSCRIPT_TURNS = 12
    N8N_FAILURE_THRESHOLD   = 3

    def __init__(self, session_id, patient_name=None, patient_id=None):
        super().__init__()
        self.session_id   = session_id
        self.patient_name = patient_name or TESTING_PATIENT_NAME
        self.patient_id   = patient_id or PATIENT_ID

        self._bot_speaking            = False
        self._buffer                  = []
        self._debounce_task           = None
        self._inflight_task           = None
        self._last_reply              = ""
        self._should_end_after_speech = False
        self._task                    = None
        self._latest_utterance_at     = 0.0
        self._pending_reply           = None
        self._silence_timeout_task    = None

        self._transcript = []

        self._last_processed_text = ""
        self._last_processed_at   = time.monotonic()
        self._user_speaking_now   = False

        self._n8n_consecutive_failures = 0
        self._n8n_session    = None
        self._openai_session = None

        self._first_patient_turn_done = False

        # ── NEW: transcript sirf ek baar POST ho — duplicate block ────────────
        self._transcript_sent = False

    # ── sessions ──────────────────────────────────────────────────────────────
    async def _get_n8n_session(self):
        if self._n8n_session is None or self._n8n_session.closed:
            self._n8n_session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=5, keepalive_timeout=300))
        return self._n8n_session

    async def _get_openai_session(self):
        if self._openai_session is None or self._openai_session.closed:
            self._openai_session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=5, keepalive_timeout=300),
                headers={"Authorization": f"Bearer {os.getenv('OPENAI_API_KEY', '')}",
                         "Content-Type": "application/json"})
        return self._openai_session

    async def prewarm(self):
        try:
            await self._get_n8n_session()
            await self._get_openai_session()
            logger.info("DrSaraAgent: sessions prewarmed")
        except Exception as e:
            logger.warning(f"Agent prewarm: {e}")

    async def close_sessions(self):
        for s in (self._n8n_session, self._openai_session):
            if s and not s.closed:
                try: await s.close()
                except: pass

    # ══════════════════════════════════════════════════════════════════════════
    # NEW: send_transcript_to_intake
    # Yeh function [END_CALL] par bhi aur Disconnect button par bhi call hota hai.
    # _transcript_sent flag ki wajah se double POST nahi hogi.
    # ══════════════════════════════════════════════════════════════════════════
    async def send_transcript_to_intake(self):
        """
        Puri conversation ka transcript IMC form mein save karne ke liye
        sara-intake-extract webhook par POST karta hai.
        Sirf ek baar fire hota hai — chahe [END_CALL] se ho ya Disconnect button se.
        """
        if self._transcript_sent:
            logger.info("⏭️  Transcript already sent — duplicate POST blocked.")
            return

        self._transcript_sent = True
        logger.info(f"📤 Sending transcript to intake webhook — turns: {len(self._transcript)}")

        try:
            s = await self._get_n8n_session()
            payload = {
                "session_id": self.session_id,
                "patient_id": self.patient_id,
                "transcript": self._transcript,
            }
            async with s.post(
                INTAKE_WEBHOOK_URL,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=30)
            ) as r:
                logger.info(f"✅ Intake transcript accepted — HTTP {r.status}")
        except Exception as e:
            logger.error(f"❌ Intake transcript POST failed: {e}")
            # Flag wapis reset karo taake retry ho sake agar zaroorat pade
            self._transcript_sent = False

    # ── silence repeat ─────────────────────────────────────────────────────────
    async def _wait_for_user_or_repeat(self, text):
        try:
            await asyncio.sleep(12.0)
        except asyncio.CancelledError:
            return
        if (self._user_speaking_now or self._buffer or
            (self._debounce_task and not self._debounce_task.done()) or
            (self._inflight_task and not self._inflight_task.done())):
            return
        if text and not self._should_end_after_speech:
            q = self._extract_question_for_repeat(text)
            await self.push_frame(TTSSpeakFrame(f"معاف کیجیے، آواز نہیں آئی۔ {q}"))

    @staticmethod
    def _extract_question_for_repeat(full_reply):
        text = full_reply.strip().strip("*").strip()
        sentences = re.split(r"(?<=[.!?])\s+", text)
        for s in reversed(sentences):
            if s.strip().endswith("?"): return s.strip()
        for s in reversed(sentences):
            if s.strip(): return s.strip()
        return text

    # ── transcription normalizer ───────────────────────────────────────────────
    async def _normalize_transcription(self, text):
        if not text.strip(): return text
        stripped = text.replace(" ","").replace(".","").replace(",","").replace("،","").replace("۔","")
        if stripped.isdigit(): return text
        ts = text.strip()
        if ts in QUICK_RESPONSES:
            return COMMON_URDU_BYPASS.get(ts, text)
        tl = ts.lower()
        if tl in QUICK_RESPONSES:
            return COMMON_URDU_BYPASS.get(tl, COMMON_URDU_BYPASS.get(ts, text))
        if ts in COMMON_URDU_BYPASS: return COMMON_URDU_BYPASS[ts]
        if tl in COMMON_URDU_BYPASS: return COMMON_URDU_BYPASS[tl]
        has_arabic = any("\u0600" <= ch <= "\u06FF" for ch in text)
        if has_arabic:
            norm = ts
            if norm in COMMON_URDU_BYPASS: return COMMON_URDU_BYPASS[norm]
            return text
        return text

    # ── n8n call ───────────────────────────────────────────────────────────────
    def _recent_transcript_payload(self):
        return self._transcript[-self.RECENT_TRANSCRIPT_TURNS:]

    async def call_n8n(self, text: str) -> str:
        try:
            s = await self._get_n8n_session()
            payload = {
                "patient_text":       text,
                "session_id":         self.session_id,
                "known_patient_name": self.patient_name,
                "recent_transcript":  self._recent_transcript_payload(),
            }
            async with s.post(N8N_WEBHOOK_URL, json=payload,
                timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status != 200:
                    logger.warning(f"n8n HTTP {r.status}")
                    return ""
                raw = await r.text()
                if not raw or not raw.strip():
                    logger.warning("n8n returned empty body")
                    return ""
                raw_clean = raw.strip().lstrip("\ufeff").lstrip("=")
                try:
                    data = _json.loads(raw_clean)
                except _json.JSONDecodeError:
                    logger.error(
                        f"n8n returned non-JSON (HTTP 200). "
                        f"Content-Type: {r.headers.get('content-type', 'unknown')}. "
                        f"Body preview: {raw[:200]!r}"
                    )
                    return ""
                if isinstance(data, list): data = data[0] if data else {}
                if not isinstance(data, dict):
                    logger.warning(f"n8n returned unexpected type: {type(data).__name__}")
                    return ""
                reply = data.get("doctor_reply") or data.get("Dr Sara Reply") or ""
                return reply.strip() if isinstance(reply, str) else ""
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            logger.warning("n8n timeout")
            return ""
        except Exception as e:
            logger.error(f"n8n call failed: {e}")
            return ""

    # ── greeting (n8n call nahi hota start pe) ────────────────────────────────
    async def send_start_to_n8n(self) -> str:
        logger.info(f"→ Greeting patient: '{self.patient_name}' (n8n NOT called at start)")

        greeting = (
            f"اسلام علیکم {self.patient_name} صاحب! IMC Rehab Services میں خوش آمدید۔ "
            f"میرا نام Saara ہے اور میں Professor Hafiz Asim صاحب کی Assistant ہوں۔ "
            f"آپ سے کچھ معلومات چاہیے ہوں گی جو کہ Professor صاحب سے شیئر کر دی جائیں گی۔ "
            f"بتائیے، آپ Doctor صاحب کو کیوں دکھانا چاہتے ہیں؟ کیا مسئلہ ہے؟"
        )

        # Transcript mein greeting inject karo taake n8n dobara intro na bheje
        self._transcript.append({
            "patient_text": f"[SYSTEM] Greeting delivered to {self.patient_name}",
            "doctor_reply": greeting
        })

        return greeting

    # ── core send loop ─────────────────────────────────────────────────────────
    async def _send_after_debounce(self):
        try:
            await asyncio.sleep(self.DEBOUNCE_SECS)
        except asyncio.CancelledError:
            return

        raw = " ".join(self._buffer).strip()
        self._buffer = []

        if len(raw) < self.MIN_CHARS:
            logger.info(f"Too short ({len(raw)} chars): '{raw}' — asking to repeat")
            await self.push_frame(TTSSpeakFrame(random.choice(GARBAGE_CLARIFICATIONS)))
            return

        if is_garbage(raw):
            logger.info(f"Garbage: '{raw[:80]}'")
            await self.push_frame(TTSSpeakFrame(random.choice(GARBAGE_CLARIFICATIONS)))
            return

        turn_started_at = self._latest_utterance_at

        try:
            utterance = await asyncio.wait_for(self._normalize_transcription(raw), timeout=4)
        except Exception as e:
            logger.error(f"Normalize: {e}")
            utterance = raw

        if utterance.strip().upper() == "UNCLEAR":
            await self.push_frame(TTSSpeakFrame(random.choice(GARBAGE_CLARIFICATIONS)))
            return

        if utterance != raw:
            logger.info(f"Patient (raw): {raw}")
        logger.info(f"Patient: {utterance}")

        # Emergency check
        if is_emergency(utterance):
            logger.warning(f"🚨 EMERGENCY: '{utterance[:120]}'")
            self._transcript.append({"patient_text": utterance, "doctor_reply": EMERGENCY_REPLY})
            self._last_reply = EMERGENCY_REPLY
            self._should_end_after_speech = True
            # Emergency mein bhi transcript save karo
            asyncio.create_task(self.send_transcript_to_intake())
            await self.push_frame(TTSSpeakFrame(EMERGENCY_REPLY))
            return

        self._last_processed_text = utterance
        self._last_processed_at   = time.monotonic()

        if self._inflight_task and not self._inflight_task.done():
            self._inflight_task.cancel()

        self._inflight_task = asyncio.create_task(self.call_n8n(utterance))
        try:
            reply = await self._inflight_task
        except asyncio.CancelledError:
            return

        # Pehle n8n reply se greeting filter karo (edge case)
        if not self._first_patient_turn_done:
            self._first_patient_turn_done = True
            if reply and (
                reply.strip().startswith("اسلام علیکم") or
                "IMC Rehab Services" in reply or
                "خوش آمدید" in reply
            ):
                logger.warning(
                    f"⚠️ n8n sent duplicate greeting on first turn — DROPPED. "
                    f"Preview: {reply[:80]}"
                )
                self._inflight_task = asyncio.create_task(
                    self.call_n8n(f"[CONTEXT] Greeting already done. Patient said: {utterance}")
                )
                try:
                    reply = await self._inflight_task
                except asyncio.CancelledError:
                    return

        if reply:
            self._n8n_consecutive_failures = 0
        else:
            self._n8n_consecutive_failures += 1
            if self._n8n_consecutive_failures >= self.N8N_FAILURE_THRESHOLD:
                reply = ("معاف کیجیے، ابھی سرور سے رابطہ نہیں ہو رہا۔ "
                         "برائے کرم ہسپتال سے رابطہ کریں۔ اللہ حافظ۔ [END_CALL]")
            else:
                reply = random.choice(GARBAGE_CLARIFICATIONS)

        if self._latest_utterance_at > turn_started_at:
            logger.info("Stale reply dropped")
            return

        if self._bot_speaking:
            self._pending_reply = reply
            return

        # ── END_CALL detect karo ─────────────────────────────────────────────
        end_call = "[END_CALL]" in reply
        if end_call:
            reply = reply.replace("[END_CALL]", "").strip()
            self._should_end_after_speech = True
            # Sara ne khud call end ki — transcript save karo
            asyncio.create_task(self.send_transcript_to_intake())

        if reply and reply == self._last_reply:
            return
        if reply:
            self._last_reply = reply

        self._transcript.append({
            "patient_text": utterance,
            "doctor_reply": reply if reply else "[END_CALL]"
        })
        self._last_processed_text = ""

        if reply:
            logger.info(f"Sara: {reply}")
            await self.push_frame(TTSSpeakFrame(reply))
        elif end_call:
            if self._silence_timeout_task and not self._silence_timeout_task.done():
                self._silence_timeout_task.cancel()
            await asyncio.sleep(1.0)
            if self._task:
                result = self._task.cancel()
                if asyncio.iscoroutine(result): await result

    # ── frame processor ────────────────────────────────────────────────────────
    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)

        if isinstance(frame, BotStartedSpeakingFrame):
            self._bot_speaking = True
            self._last_processed_text = ""
            if self._silence_timeout_task and not self._silence_timeout_task.done():
                self._silence_timeout_task.cancel()

        elif isinstance(frame, BotStoppedSpeakingFrame):
            self._bot_speaking = False
            if self._pending_reply and not self._should_end_after_speech:
                pending = self._pending_reply
                self._pending_reply = None
                await self.push_frame(TTSSpeakFrame(pending))
                return
            if self._should_end_after_speech:
                self._should_end_after_speech = False
                await asyncio.sleep(1.0)
                if self._task:
                    result = self._task.cancel()
                    if asyncio.iscoroutine(result): await result
                return
            if self._last_reply:
                self._silence_timeout_task = asyncio.create_task(
                    self._wait_for_user_or_repeat(self._last_reply))

        elif isinstance(frame, UserStartedSpeakingFrame):
            self._user_speaking_now = True
            if self._silence_timeout_task and not self._silence_timeout_task.done():
                self._silence_timeout_task.cancel()
            await self.push_frame(frame, direction)

        elif isinstance(frame, (TranscriptionFrame, TextFrame)):
            self._user_speaking_now = False
            if self._silence_timeout_task and not self._silence_timeout_task.done():
                self._silence_timeout_task.cancel()
            text = frame.text.strip()
            if not text:
                await self.push_frame(frame, direction)
                return
            now = time.monotonic()
            self._latest_utterance_at = now
            if self._last_processed_text and (now - self._last_processed_at) < self.MERGE_WINDOW_SECS:
                self._buffer.insert(0, self._last_processed_text)
                self._last_processed_text = ""
            if self._inflight_task and not self._inflight_task.done():
                self._inflight_task.cancel()
            if self._debounce_task and not self._debounce_task.done():
                self._debounce_task.cancel()
            self._buffer.append(text)
            self._debounce_task = asyncio.create_task(self._send_after_debounce())
            return

        await self.push_frame(frame, direction)


# ══════════════════════════════════════════════════════════════════════════════
# MIC GATE
# ══════════════════════════════════════════════════════════════════════════════

class MicGate(FrameProcessor):
    def __init__(self):
        super().__init__()
        self._bot_speaking = False

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if isinstance(frame, BotStartedSpeakingFrame):
            self._bot_speaking = True
        elif isinstance(frame, BotStoppedSpeakingFrame):
            self._bot_speaking = False
            await asyncio.sleep(0.1)
        if self._bot_speaking and isinstance(frame, AudioRawFrame):
            return
        await self.push_frame(frame, direction)


# ══════════════════════════════════════════════════════════════════════════════
# BOT ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

async def run_bot(transport: BaseTransport, runner_args: RunnerArguments):
    session_id = str(uuid.uuid4())
    logger.info(f"Session: {session_id}")

    vad = VADProcessor(vad_analyzer=SileroVADAnalyzer(
        sample_rate=16000,
        params=VADParams(confidence=0.70, start_secs=0.20, stop_secs=0.80, min_volume=0.22)))

    stt = GroqSTTService(
        api_key=os.getenv("GROQ_API_KEY"),
        settings=GroqSTTService.Settings(
            model="whisper-large-v3", language="ur",
            prompt=WHISPER_PROMPT, temperature=0))

    tts = (EdgeUrduTTS(voice=EDGE_TTS_VOICE) if USE_EDGE_TTS
           else OpenAITTS(voice=OPENAI_TTS_VOICE, model=OPENAI_TTS_MODEL))
    logger.info(f"TTS: {'edge-tts' if USE_EDGE_TTS else 'OpenAI'}")

    agent = DrSaraAgent(
        session_id=session_id,
        patient_name=TESTING_PATIENT_NAME,
        patient_id=PATIENT_ID,
    )

    await asyncio.gather(
        agent.prewarm(),
        tts.prewarm() if hasattr(tts, "prewarm") else asyncio.sleep(0),
        return_exceptions=True)

    pipeline = Pipeline([
        transport.input(), MicGate(), vad, stt, agent, tts, transport.output()])

    task = PipelineTask(
        pipeline,
        params=PipelineParams(enable_metrics=True, allow_interruptions=False),
        idle_timeout_secs=3600)
    agent._task = task

    @transport.event_handler("on_client_connected")
    async def on_connected(transport, client):
        global LAST_GREETING_TIME
        import time as _time

        current_time = _time.time()

        # Duplicate greeting guard — 10 second window
        if current_time - LAST_GREETING_TIME < 10:
            logger.warning("⚠️ Duplicate on_connected — greeting blocked.")
            return

        LAST_GREETING_TIME = current_time

        logger.info(f"Patient connected — name: '{agent.patient_name}', id: {agent.patient_id}")

        greeting = await agent.send_start_to_n8n()
        logger.info(f"Opening greeting queued.")
        agent._last_reply = greeting
        await task.queue_frames([TTSSpeakFrame(greeting)])

    @transport.event_handler("on_client_disconnected")
    async def on_disconnected(transport, client):
        logger.info("Patient disconnected (button pressed or browser closed)")

        # ── Disconnect button ya browser close — transcript save karo ─────────
        # Agar [END_CALL] se pehle hi ho gaya, tab bhi data save hoga.
        # Agar pehle se save ho chuka hai (_transcript_sent=True), duplicate nahi hoga.
        asyncio.create_task(agent.send_transcript_to_intake())

        # Cleanup
        for attr in ("_inflight_task", "_debounce_task", "_silence_timeout_task"):
            t = getattr(agent, attr, None)
            if t and not t.done():
                t.cancel()

        await agent.close_sessions()
        result = task.cancel()
        if asyncio.iscoroutine(result):
            await result

    runner = PipelineRunner(handle_sigint=runner_args.handle_sigint)
    await runner.run(task)


transport_params = {
    "webrtc": lambda: TransportParams(
        audio_in_enabled=True,
        audio_out_enabled=True,
        audio_in_sample_rate=16000,
        audio_out_sample_rate=24000,
        audio_in_passthrough=True,
        video_in_enabled=False,
        video_out_enabled=False)
}


async def bot(runner_args: RunnerArguments):
    transport = await create_transport(runner_args, transport_params)
    await run_bot(transport, runner_args)


if __name__ == "__main__":
    from pipecat.runner.run import main as pipecat_main
    if "--transport" not in sys.argv:
        sys.argv.extend(["--transport", "webrtc"])
    pipecat_main()
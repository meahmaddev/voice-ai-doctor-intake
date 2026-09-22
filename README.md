# Sara — AI Medical Intake Voice Bot

An Urdu-language AI voice assistant that conducts a short, structured intake for **IMC Rehab Services, Lahore**. Sara speaks with patients over WebRTC, understands natural Urdu speech, and collects the chief complaint plus vitals — all before they meet the doctor. See [`CHANGELOG.md`](./CHANGELOG.md) for the full history of how this evolved.

## What It Does

When a patient connects, Sara greets them, asks why they want to see the doctor, then asks four short vitals questions. Five questions total, one per turn — the whole intake is brief by design.

**Phase 1 — Chief Complaint (1 question)**
The patient's first answer to "why do you want to see the doctor" *is* the PT Diagnosis. Sara doesn't probe further into location/duration/pattern — she acknowledges it and moves on.

**Phase 2 — Vitals (4 questions)**
Blood pressure, pulse rate, weight, temperature — one at a time. If the patient doesn't know a reading, Sara accepts that and continues rather than pushing for a number.

At the end, Sara confirms the information has been shared with Professor Hafiz Asim and closes the call.

## Architecture

```
Patient (WebRTC)
       │
  [ MicGate ]          — blocks mic input while Sara is speaking
       │
  [ Silero VAD ]       — detects when the patient is actually talking
       │
  [ Groq Whisper ]     — transcribes Urdu speech to text (biased toward vitals numbers)
       │
  [ DrSaraAgent ]      — debounce, garbage filter, emergency detection
       │
  [ OpenAI chat/completions ]  — direct call (default path)
       │
  [ Edge TTS ]         — converts Sara's reply to Urdu audio (ur-PK-UzmaNeural)
       │
       ▼
  Patient (WebRTC)

  On [END_CALL]:
  transcript → OpenAI extraction (5 fields) → IMC hospital form (Basic Auth)
```

`USE_DIRECT_OPENAI` near the top of `agent.py` is a feature flag (default `True`). The conversation and intake-extraction calls go straight to OpenAI in the same process — no external workflow engine required. Setting it to `False` falls back to the two n8n workflows included in this repo, hitting a hardcoded webhook URL, with no other code changes needed. Conversation memory lives in `self._transcript` for the duration of the call either way — there's no external memory store to keep in sync.

## Tech Stack

| Layer | Technology |
|---|---|
| Real-time transport | WebRTC via Pipecat |
| Voice activity detection | Silero VAD |
| Speech-to-text | Groq Whisper large-v3 (Urdu) |
| Language model | GPT-4o-mini via direct OpenAI API call (n8n optional fallback) |
| Conversation memory | In-process, per-call (`self._transcript`) |
| Text-to-speech | Microsoft Edge TTS — `ur-PK-UzmaNeural` (or OpenAI TTS, see below) |
| Patient data | IMC Hospital REST API (Basic Auth) |

## Features

**Natural Urdu handling** — the system handles Urdu script, Roman Urdu, and mixed input. A tuned garbage filter rejects Whisper hallucinations, foreign-language bleed-through, and repeated phrases without disturbing real speech.

**Unclear speech vs. off-topic questions** — garbled or nonsensical transcriptions are treated as mis-heard audio (Sara re-asks the same question) rather than being classified as an irrelevant question, which previously could reset the conversation to an earlier phase.

**Numeric-answer STT bias** — since Phase 2 is entirely numeric, the Whisper bias prompt includes example vitals-style number phrases to improve recognition accuracy for BP/pulse/weight/temperature answers.

**Emergency detection** — runs in Python before any LLM call, so there's zero added latency. Covers chest pain, stroke symptoms, breathing difficulties, severe bleeding, and suicidal ideation, in both Urdu script and Roman Urdu. The call ends automatically once triggered.

**Silence handling** — if the patient doesn't respond for 12 seconds, Sara repeats just the question, not the full previous reply.

**Reliable intake delivery** — the transcript-extraction POST to the IMC form is explicitly awaited (with a capped timeout) before the pipeline shuts down, so a late-arriving response can't get silently dropped when a call ends.

**Graceful failure** — if the brain call fails three times in a row, Sara apologises, asks the patient to contact the hospital directly, and ends the call cleanly.

## Project Structure

```
.
├── agent.py              # Main Pipecat pipeline — VAD, STT, agent logic, TTS, IMC save
├── Dr Sara Brain.json    # n8n workflow — conversation LLM (optional fallback)
├── Data Send to IMC.json # n8n workflow — extraction + IMC save (optional fallback)
├── .env.example           # Documents every environment variable the code reads
├── CHANGELOG.md           # History of fixes and architecture changes
└── README.md
```

## Setup

### 1. Clone the repository
```bash
git clone https://github.com/meahmaddev/voice-ai-doctor-intake.git
cd voice-ai-doctor-intake
```

### 2. Install Python dependencies
```bash
pip install pipecat-ai[webrtc] aiohttp edge-tts groq python-dotenv loguru pydub soundfile numpy
```
On **Python 3.13+**, `pydub` also needs the `audioop` backport, since that module was removed from the standard library:
```bash
pip install audioop-lts
```
You'll also need `ffmpeg` on your system for audio conversion:
```bash
# Ubuntu / Debian
sudo apt install ffmpeg
# macOS
brew install ffmpeg
# Windows — see https://ffmpeg.org/download.html and add it to PATH
```

### 3. Configure environment variables
Copy `.env.example` to `.env` and fill in real values:
```bash
cp .env.example .env
```
See [Environment Variables Reference](#environment-variables-reference) below for what each one does.

### 4. (Optional) Import the n8n workflows
Only needed if you plan to run with `USE_DIRECT_OPENAI = False`. Otherwise skip this step entirely.
1. Open your n8n instance
2. Workflows → Import from file → select `Dr Sara Brain.json`, then `Data Send to IMC.json`
3. Add your OpenAI credentials under each workflow's OpenAI node
4. Activate both workflows

### 5. Run the bot
```bash
python agent.py --transport webrtc
```
Then open `http://localhost:7860` in a browser.

## How the Intake Protocol Works

Sara follows a strict conversation flow defined in `SARA_SYSTEM_PROMPT` (written entirely in Urdu). Hard rules enforced by the prompt:

- One question per turn, no exceptions
- Phase 1 is a single question — the patient's first answer to "why are you here" is taken as the complete chief complaint, no follow-up probing
- Unclear/garbled speech is treated as a mis-heard turn (re-ask the same question), not as an off-topic question — this distinction matters because misclassifying it previously caused the conversation to regress to an earlier phase
- Empathetic acknowledgement before moving to the next question
- The `[END_CALL]` tag may only appear in the conclusion or an emergency response
- No duplicate greeting — the pipeline delivers the opening greeting directly in Python, so the LLM starts at Phase 1

## Emergency Handling

Emergency detection runs in Python before any brain call, so there is zero latency. It covers:
- Chest pain and heart attack symptoms
- Stroke symptoms (facial drooping, slurred speech, arm weakness)
- Breathing difficulties
- Severe bleeding
- Suicidal ideation

Both Urdu script and Roman Urdu variants are covered. When triggered, Sara immediately says:

> یہ ایمرجنسی لگ رہی ہے۔ فوراً 1122 پر کال کیجیے یا کسی قریبی ہسپتال کی ایمرجنسی میں جائیے۔

The call then ends automatically.

## IMC Hospital API Contract

Confirmed via direct Postman testing against the real endpoint — `POST https://www.imchospital.com.pk/api/vital-science-record` (Basic Auth), form-urlencoded:

```json
{
  "appointment_id": "15424",
  "temperature": "98.6",
  "blood_pressure": "120/80",
  "pluse_rate": "72",
  "weight": "92",
  "pt_diagnostics": "having diabaties"
}
```

Two things worth knowing if you're extending this:
- The API takes `appointment_id`, not `patient_id` — the env var is named `APPOINTMENT_ID` to match.
- The field is genuinely spelled `pluse_rate` on the hospital's side, not a typo to "fix" — matching it exactly is what makes the save work.

## Environment Variables Reference

| Variable | Required | Description |
|---|---|---|
| `GROQ_API_KEY` | Yes | Groq API key for Whisper STT |
| `OPENAI_API_KEY` | Yes | OpenAI API key — used for the conversation LLM and intake extraction (direct path), and optionally for TTS |
| `APPOINTMENT_ID` | Yes | Hospital appointment ID — the IMC API keys records by appointment, not by patient |
| `IMC_API_USER` | Yes | Hospital API username (Basic Auth) |
| `IMC_API_PASS` | Yes | Hospital API password (Basic Auth) |
| `TESTING_PATIENT_NAME` | No | Name used in the greeting for local testing. Default: مریض |
| `EDGE_TTS_RATE` | No | Speech rate for Edge TTS. Default: `-15%` |
| `OPENAI_TTS_SPEED` | No | Speed multiplier if using OpenAI TTS. Default: `0.85` |

## Switching TTS Provider

By default the bot uses Microsoft Edge TTS with the `ur-PK-UzmaNeural` voice. To switch to OpenAI TTS, open `agent.py` and change:
```python
USE_EDGE_TTS = False
```
OpenAI TTS has lower latency, but the Urdu voice quality is not as natural as Edge TTS for this use case.

## Known Limitations

- `APPOINTMENT_ID` is currently set via environment variable. In production this should come from the WebRTC session metadata or a pre-call lookup system.
- Conversation memory lives only for the duration of a call (`self._transcript`, in-process). If the process restarts mid-call, that history is lost — same limitation applies to the n8n fallback's buffer window.
- Whisper occasionally hallucinates short phrases in other languages or produces nonsense on unclear audio. The garbage filter and guardrail logic handle most of these cases, but very short or heavily accented utterances can still slip through.
- The vitals field names (`temperature`, `blood_pressure`, `pluse_rate`, `weight`) were confirmed via a single Postman test against the real API — worth periodically re-verifying against the hospital's actual records if the API ever changes.

## Contributing

This project is purpose-built for IMC Rehab Services. If you're adapting it for another clinic, language, or field set, the main areas to customise:
- `SARA_SYSTEM_PROMPT` in `agent.py` — the intake script and phases
- `EXTRACTION_SYSTEM_PROMPT` in `agent.py` — what gets pulled out of the transcript and sent to the hospital API
- `WHISPER_PROMPT` — adjust for your hospital/language context and expected answer format
- `EDGE_TTS_VOICE` — choose a different language voice from the Edge TTS voice list
- `EMERGENCY_KEYWORDS` — extend or translate for your language

## License

Private — IMC Rehab Services, Lahore. All rights reserved.
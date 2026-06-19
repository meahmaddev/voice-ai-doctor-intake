# Sara — AI Medical Intake Voice Bot

> An Urdu-language AI voice assistant that conducts structured medical intake assessments for IMC Rehab Services, Lahore. Sara speaks with patients over WebRTC, understands natural Urdu speech, and collects a full clinical history — all before they meet the doctor.

---

## What It Does

When a patient connects to the system, Sara greets them by name, walks them through a two-phase intake interview, and hands the collected information to Professor Hafiz Asim's team. The entire conversation happens in spoken Urdu — no typing, no forms, no waiting.

**Phase 1 — Disease Details**
Sara asks about the patient's chief complaint: where it hurts, how long it has been going on, whether it is getting worse, whether the pain spreads, and what makes it better or worse.

**Phase 2 — Medical History**
Sara systematically checks for diabetes, blood pressure, sleep medications, anxiety/depression, heart conditions, drug allergies, gastrointestinal issues, and prior surgeries.

At the end, Sara confirms that the information has been shared with the doctor and closes the call gracefully.

---

## Architecture

```
Patient (WebRTC)
       │
       ▼
  [ MicGate ]          — blocks mic input while Sara is speaking
       │
  [ Silero VAD ]       — detects when the patient is actually talking
       │
  [ Groq Whisper ]     — transcribes Urdu speech to text
       │
  [ DrSaraAgent ]      — core logic: debounce, garbage filter, emergency detection
       │
  [ n8n Webhook ]      — GPT-4o-mini brain with persistent session memory
       │
  [ Edge TTS ]         — converts Sara's reply to Urdu audio
       │
       ▼
  Patient (WebRTC)
```

The agent is stateless between turns — all conversation memory lives in n8n's buffer window, keyed by session ID.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Real-time transport | WebRTC via Pipecat |
| Voice activity detection | Silero VAD |
| Speech-to-text | Groq Whisper large-v3 (Urdu) |
| Language model | GPT-4o-mini via n8n LangChain agent |
| Conversation memory | n8n Buffer Window (25 turns, per session) |
| Text-to-speech | Microsoft Edge TTS — `ur-PK-UzmaNeural` |
| Orchestration | n8n self-hosted |
| Patient data | IMC Hospital REST API (Basic Auth) |

---

## Features

**Natural Urdu handling**
The system handles Urdu script, Roman Urdu, and mixed input. A carefully tuned garbage filter rejects Whisper hallucinations, foreign language bleed-through, and repeated phrases without disturbing real speech.

**Patient name auto-detection**
On startup, the bot fetches the patient's name from the IMC hospital API using their patient ID. The greeting is personalised before the patient even connects.

**Emergency detection**
If a patient mentions chest pain, difficulty breathing, stroke symptoms, or suicidal ideation — in either Urdu script or Roman Urdu — the bot immediately provides emergency guidance and ends the call.

**Silence handling**
If the patient does not respond for 12 seconds, Sara repeats her last question. She extracts just the question part, not the full reply, so it does not feel robotic.

**Graceful failure**
If the n8n backend fails three times in a row, Sara apologises, asks the patient to contact the hospital directly, and closes the call cleanly.

---

## Project Structure

```
.
├── bot.py              # Main Pipecat pipeline — VAD, STT, agent logic, TTS
├── n8n_workflow.json   # n8n workflow — LangChain agent, memory, webhook
├── .env                # Environment variables (not committed)
└── README.md
```

---

## Setup

### 1. Clone the repository

```bash
git clone https://github.com/your-org/sara-voice-bot.git
cd sara-voice-bot
```

### 2. Install Python dependencies

```bash
pip install pipecat-ai[webrtc] aiohttp edge-tts groq python-dotenv loguru pydub soundfile numpy
```

You will also need `ffmpeg` installed on your system for audio conversion:

```bash
# Ubuntu / Debian
sudo apt install ffmpeg

# macOS
brew install ffmpeg
```

### 3. Configure environment variables

Create a `.env` file in the project root:

```env
# API Keys
GROQ_API_KEY=your_groq_api_key
OPENAI_API_KEY=your_openai_api_key

# Patient Configuration
PATIENT_ID=1487
PATIENT_NAME_FALLBACK=مریض

# IMC Hospital API
IMC_API_BASE=https://imchospital.com.pk/api
IMC_API_USER=your_hospital_api_username
IMC_API_PASS=your_hospital_api_password

# n8n
N8N_WEBHOOK_URL=https://your-n8n-instance.com/webhook/sara-doctor

# TTS (optional tuning)
EDGE_TTS_RATE=-15%
OPENAI_TTS_SPEED=0.85
```

### 4. Import the n8n workflow

1. Open your n8n instance
2. Go to **Workflows → Import from file**
3. Select `n8n_workflow.json`
4. Add your OpenAI credentials under the **OpenAI Chat Model** node
5. Activate the workflow

### 5. Run the bot

```bash
python bot.py --transport webrtc
```

---

## n8n Workflow Overview

The workflow receives a POST from `bot.py` on every patient utterance and returns Sara's next reply.

```
Webhook → Fetch Patient Name → Dr Sara Brain → Dr Reply (JS) → Respond to Webhook
                                      ↑               ↑
                               OpenAI GPT-4o-mini   Dr Memory (25 turns)
```

**Webhook** receives `patient_text`, `session_id`, `known_patient_name`, and `patient_id`.

**Fetch Patient Name** makes a GET request to the IMC hospital API to resolve the patient's full name from their ID. This runs on every turn so the LLM always has the correct name in context.

**Dr Sara Brain** is a LangChain agent with a detailed Urdu system prompt that enforces the two-phase intake protocol, one question per turn, and emergency handling.

**Dr Memory** is an in-memory buffer window scoped by `session_id`, giving the LLM the last 25 turns of context.

**Dr Reply** is a small JavaScript node that safely extracts the `output` field and provides a fallback string if the LLM returns nothing.

---

## How the Intake Protocol Works

Sara follows a strict conversation flow defined in the LLM system prompt. The prompt is written entirely in Urdu and enforces several hard rules:

- One question per turn, no exceptions
- Skip Phase 1 Question 1 if the patient already mentioned the affected body part
- Use empathetic acknowledgements before asking the next question
- The `[END_CALL]` tag may only appear in the conclusion or an emergency response
- No duplicate greeting — the pipeline delivers the opening greeting directly, so the LLM starts at Phase 1

---

## Emergency Handling

Emergency detection runs in Python before the n8n call, so there is zero latency. It covers:

- Chest pain and heart attack symptoms
- Stroke symptoms (facial drooping, slurred speech, arm weakness)
- Breathing difficulties
- Severe bleeding
- Suicidal ideation

Both Urdu script and Roman Urdu variants are covered. When triggered, Sara immediately says:

> *یہ ایمرجنسی لگ رہی ہے۔ فوراً 1122 پر کال کیجیے یا کسی قریبی ہسپتال کی ایمرجنسی میں جائیے۔*

The call then ends automatically.

---

## Environment Variables Reference

| Variable | Required | Description |
|---|---|---|
| `GROQ_API_KEY` | Yes | Groq API key for Whisper STT |
| `OPENAI_API_KEY` | Yes | OpenAI API key (used in n8n for GPT-4o-mini) |
| `PATIENT_ID` | Yes | Hospital patient ID to look up |
| `IMC_API_BASE` | Yes | Base URL for the IMC hospital REST API |
| `IMC_API_USER` | Yes | Hospital API username (Basic Auth) |
| `IMC_API_PASS` | Yes | Hospital API password (Basic Auth) |
| `PATIENT_NAME_FALLBACK` | No | Name to use if API lookup fails. Default: `مریض` |
| `EDGE_TTS_RATE` | No | Speech rate for Edge TTS. Default: `-15%` |
| `OPENAI_TTS_SPEED` | No | Speed multiplier if using OpenAI TTS. Default: `0.85` |

---

## Switching TTS Provider

By default the bot uses Microsoft Edge TTS with the `ur-PK-UzmaNeural` voice, which produces natural-sounding Urdu. To switch to OpenAI TTS, open `bot.py` and change:

```python
USE_EDGE_TTS = False
```

OpenAI TTS streams PCM directly and has lower latency, but the Urdu voice quality is not as natural as Edge TTS for this use case.

---

## Known Limitations

- `PATIENT_ID` is currently set via environment variable. In production this should come from the WebRTC session metadata or a pre-call lookup system.
- The n8n memory buffer resets if the workflow is restarted mid-call. For production, consider using Redis or a database-backed memory node.
- Whisper occasionally hallucinates short phrases in other languages. The garbage filter handles most of these cases, but edge cases may still slip through with very short utterances.

---

## Contributing

This project is purpose-built for IMC Rehab Services. If you are adapting it for another clinic or language, the main areas to customise are:

- `WHISPER_PROMPT` in `bot.py` — adjust for your hospital/language context
- The system prompt in the **Dr Sara Brain** n8n node — rewrite the intake phases for your specialty
- `EDGE_TTS_VOICE` — choose a different language voice from the [Edge TTS voice list](https://learn.microsoft.com/en-us/azure/ai-services/speech-service/language-support)
- `EMERGENCY_KEYWORDS` — extend or translate for your language

---

## License

Private — IMC Rehab Services, Lahore. All rights reserved.

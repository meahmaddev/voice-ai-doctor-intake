# Changelog

All notable changes to Sara (the Urdu intake voice bot) are documented here.
Format loosely follows [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

### Fixed
- **Intake data silently failing to save.** The transcript→IMC POST ran as an
  unawaited background task; the pipeline would cancel and the HTTP session
  would close within ~1s of the call ending, often killing the request before
  the "Data Send to IMC" workflow (an OpenAI call + hospital API call) could
  finish. Added `wait_for_intake()`, which awaits that task (capped at 8s)
  before shutdown, in both the `[END_CALL]` path and `on_disconnected`.
- **Garbled STT input mis-triggering the off-topic guardrail.** Unclear/noisy
  transcriptions (e.g. Whisper mishearing background noise) were sometimes
  classified by the LLM as an irrelevant question, which reset the
  conversation to an earlier phase. Added an explicit rule: unclear speech
  that doesn't logically answer the question just asked is now treated as
  "didn't catch that" and Sara re-asks the *same* question, never regresses.

### Changed
- **Migrated the core pipeline from n8n webhooks to direct OpenAI calls.**
  Both n8n workflows ("Dr Sara Brain" and "Data Send to IMC") are now
  optional — `USE_DIRECT_OPENAI` (default `True`) routes conversation and
  intake extraction straight through OpenAI's `chat/completions` API in the
  same process. Setting it to `False` falls back to the original n8n
  webhooks with no other code changes needed.
- **Confirmed the real IMC API contract via Postman and rebuilt the payload
  around it.** The hospital's `vital-science-record` endpoint takes
  `appointment_id` (not `patient_id`) plus `temperature`, `blood_pressure`,
  `pluse_rate` (note: not a typo — that's the field name the API actually
  uses), `weight`, and `pt_diagnostics`. Removed the previously-guessed
  `history[]`/`create[]`/`checking_date`/`checking_time` fields, which
  aren't part of the confirmed contract.
- **Renamed `PATIENT_ID` → `APPOINTMENT_ID`** across the codebase, `.env`,
  and README, since the value was always an appointment ID, not a patient
  ID — the old name was misleading given what the API actually expects.
- **Simplified the intake script** from 13 questions to 5:
  - Phase 1 (chief complaint) reduced from 5 sequential sub-questions
    (location/duration/progression/pattern/triggers) to a single question —
    the patient's first answer *is* the PT Diagnosis, no further probing.
  - Phase 2 (was an 8-question medical-history branch) replaced with 4
    vitals questions: blood pressure, pulse rate, weight, temperature.
- **Extended the Whisper bias prompt** with concrete example vitals phrases
  (numbers, not just topic description) since Phase 2 is now entirely
  numeric answers — Whisper's prompt conditioning responds to style/
  vocabulary examples, not just a topic label.

### Added
- `.env.example` documenting every environment variable the code reads.
- This changelog.

---

## Earlier (pre-changelog)
The original n8n-based prototype: WebRTC → Groq Whisper (Urdu) → n8n
("Dr Sara Brain" LangChain agent) → Edge TTS, with a second n8n workflow
extracting the transcript and saving a 3-field summary (`pt_diagnostics`,
`medical_history`, `surgical_history`) to the IMC hospital form.

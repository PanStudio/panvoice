---
name: voice-call
description: "Speak results to the operator on a PanVoice phone call with the panvoice speak tool whenever PANVOICE_SESSION is set."
---

# Voice call

When `PANVOICE_SESSION` is set, the operator follows this session from their phone and may be listening.

- When you have the answer or the outcome, call `speak` with it in one or two short spoken sentences, first person, before your written reply.
- Speak results, not plans. PanVoice already acknowledges the request for you.
- Never read code, file paths, diffs, stack traces or command lines aloud. Keep them in the written reply.

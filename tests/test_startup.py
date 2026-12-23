"""Phonon's workers read the environment while they speak, and changing it under them can crash the process."""

import subprocess
import sys

SERVE = """
import sys, types

moonshine = types.ModuleType("moonshine_voice")
moonshine.ModelArch = {"MEDIUM_STREAMING": 1}
moonshine.get_model_for_language = lambda *a: ("path", 1)
transcriber = types.ModuleType("moonshine_voice.transcriber")
transcriber.Transcriber = lambda *a: types.SimpleNamespace(set_keyterms=lambda terms: None)
sys.modules.update({"moonshine_voice": moonshine, "moonshine_voice.transcriber": transcriber})

import uvicorn
from panvoice import cli
from panvoice.voice import tts

speaking = False
def start_voices():
    global speaking
    speaking = True
def watch(event, args):
    if speaking and event in ("os.putenv", "os.unsetenv"):
        print("changed", args[0])
tts.preload = start_voices
uvicorn.run = lambda *a, **k: print("serving")
sys.addaudithook(watch)
sys.argv = ["panvoice", "serve", "--port", "18799"]
cli.main()
import os
print(os.environ["PANVOICE_URL"], os.environ["MOONSHINE_ORT_SINGLE_THREAD"])
"""


def test_the_environment_is_settled_before_the_voices_start(tmp_path):
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "PANVOICE_STATE_DIR": str(tmp_path)}
    done = subprocess.run([sys.executable, "-c", SERVE], env=env, capture_output=True, text=True, timeout=60)
    assert done.stdout.splitlines() == ["serving", "http://127.0.0.1:18799 1"], done.stderr

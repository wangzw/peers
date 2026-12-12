#!/usr/bin/env python3
"""Synthesise the demo's narration, one file per scene and language.

Every scene's narration text (its explicit narration, or its joined caption) is
synthesised once to <out>/narration-<lang>-<scene>.wav with the scene's voice.
The renderer mixes these files offline, so `make demo` needs no network; this
target is the only one that talks to a text-to-speech service.

Two providers sit behind one small seam:

- edge: Microsoft Edge's read-aloud endpoint through the pinned edge-tts client,
  which needs no key but does need network access.
- azure: Azure Speech REST, with the key and region read from AZURE_SPEECH_KEY
  and AZURE_SPEECH_REGION. No key is ever written to the repository.

The voices are Microsoft's en-US Andrew and zh-CN Yunxi neural voices. The rate
is the voice's natural rate: nothing is sped up or slowed down.
"""

import argparse
import asyncio
import os
import subprocess
import sys
import tempfile
import urllib.request
import xml.sax.saxutils as saxutils
from pathlib import Path

import yaml

VOICES = {
    "en": "en-US-AndrewNeural",
    "zh": "zh-CN-YunxiNeural",
}
LANG_TAGS = {"en": "en-US", "zh": "zh-CN"}


class EdgeProvider:
    """Microsoft Edge's read-aloud endpoint through edge-tts."""

    def __init__(self, voices):
        import edge_tts  # imported here so the azure provider needs no client

        self._edge_tts = edge_tts
        self.voices = voices

    def synthesize(self, text, lang, mp3_path):
        communicate = self._edge_tts.Communicate(text, self.voices[lang], rate="+0%")
        asyncio.run(communicate.save(str(mp3_path)))


class AzureProvider:
    """Azure Speech REST, authenticated by a key read from the environment."""

    def __init__(self, voices):
        self.voices = voices
        self.key = os.environ.get("AZURE_SPEECH_KEY", "")
        self.region = os.environ.get("AZURE_SPEECH_REGION", "")
        if not self.key or not self.region:
            raise SystemExit(
                "the azure provider needs AZURE_SPEECH_KEY and AZURE_SPEECH_REGION in the environment"
            )

    def synthesize(self, text, lang, mp3_path):
        ssml = (
            f"<speak version='1.0' xml:lang='{LANG_TAGS[lang]}'>"
            f"<voice name='{self.voices[lang]}'>{saxutils.escape(text)}</voice></speak>"
        )
        request = urllib.request.Request(
            f"https://{self.region}.tts.speech.microsoft.com/cognitiveservices/v1",
            data=ssml.encode("utf-8"),
            headers={
                "Ocp-Apim-Subscription-Key": self.key,
                "Content-Type": "application/ssml+xml",
                "X-Microsoft-OutputFormat": "audio-24khz-48kbitrate-mono-mp3",
            },
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=120) as response:
            mp3_path.write_bytes(response.read())


PROVIDERS = {"edge": EdgeProvider, "azure": AzureProvider}


def scene_text(scene, lang):
    narration = (scene.get("narration") or {}).get(lang)
    if narration:
        return narration
    caption = (scene.get("caption") or {}).get(lang) or []
    if isinstance(caption, str):
        caption = [caption]
    return " ".join(caption)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--storyboard", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--provider", default="edge", choices=sorted(PROVIDERS))
    parser.add_argument("--langs", default="en,zh")
    parser.add_argument("--scenes", default="", help="comma-separated scene ids; default all")
    args = parser.parse_args()

    storyboard = yaml.safe_load(Path(args.storyboard).read_text(encoding="utf-8"))
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    langs = [lang.strip() for lang in args.langs.split(",") if lang.strip()]
    wanted = {int(value) for value in args.scenes.split(",") if value.strip()} if args.scenes else None
    provider = PROVIDERS[args.provider](VOICES)

    written = 0
    with tempfile.TemporaryDirectory() as tmp:
        for scene in storyboard["scenes"]:
            if wanted is not None and scene["id"] not in wanted:
                continue
            for lang in langs:
                text = scene_text(scene, lang)
                if not text:
                    raise SystemExit(f"scene {scene['id']} has no {lang} narration text")
                mp3 = Path(tmp) / f"narration-{lang}-{scene['id']}.mp3"
                path = out / f"narration-{lang}-{scene['id']}.wav"
                provider.synthesize(text, lang, mp3)
                # The provider answers with MP3; decode it once to the mono WAV
                # the renderer mixes. mpg123 writes a plain PCM WAV and does not
                # estimate the duration from the bitrate as ffmpeg's MP3 demuxer
                # does for a stream without a Xing header.
                subprocess.run(
                    ["mpg123", "-q", "-w", str(path), str(mp3)],
                    check=True,
                )
                if path.stat().st_size == 0:
                    raise SystemExit(f"the provider wrote an empty file for scene {scene['id']} ({lang})")
                written += 1
                print(f"{path} ({path.stat().st_size} bytes)")
    print(f"wrote {written} narration files with {args.provider}")


if __name__ == "__main__":
    sys.exit(main())

# The narration target: the one part of the demo that talks to a text-to-speech
# service. It runs with network access and writes one MP3 per scene and
# language; the renderer only mixes those files, offline.
#
# The client and its dependencies are pinned in requirements.txt, and the base
# image by digest. Nothing here is used while recording or rendering.
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV PIP_NO_CACHE_DIR=1 \
	PIP_DISABLE_PIP_VERSION_CHECK=1 \
	PYTHONDONTWRITEBYTECODE=1

# The same snapshot the renderer image uses, so the converter is pinned too.
# mpg123 decodes the Edge client's MP3 to WAV without the duration estimate
# ffmpeg's MP3 demuxer prints for a stream that has no Xing header.
ARG DEBIAN_SNAPSHOT=20261201T000000Z
RUN printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\n' "$DEBIAN_SNAPSHOT" >/etc/apt/sources.list \
	&& rm -f /etc/apt/sources.list.d/*.sources \
	&& apt-get update \
	&& apt-get install -y --no-install-recommends mpg123=1.31.2-1+deb12u1 \
	&& apt-get clean \
	&& rm -rf /var/lib/apt/lists

COPY requirements.txt /usr/local/share/narrator-requirements.txt
RUN pip install --no-cache-dir -r /usr/local/share/narrator-requirements.txt

COPY narrate.py /usr/local/bin/narrate.py

ENTRYPOINT ["python3", "/usr/local/bin/narrate.py"]

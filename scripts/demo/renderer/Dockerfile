# The renderer of the demo: the frames are composited and the narration is
# synthesised here, so nothing but Docker runs on the host.
#
# Every tool is pinned. The Debian packages come from a snapshot.debian.org
# timestamp, so apt resolves the same versions on every build; a base image
# digest alone would not pin them, because the tag's apt sources move. The
# Python stack is pinned in requirements.txt. The voices are committed to no
# repository, so they are downloaded at build time from a fixed Hugging Face
# revision and checked against their SHA-256 before use.
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

# The snapshot the apt packages come from, and the two voice models: an
# English LJSpeech voice (public-domain dataset) and a Mandarin Chaowen voice
# (CC0 dataset). The g2pW resources are the pinyin lookup tables Piper's
# Mandarin phonemizer needs.
ARG DEBIAN_SNAPSHOT=20261201T000000Z
ARG VOICES_REVISION=5e5cbfd83ff2692b1220d72e3effc4a4a62c6dd7
ARG RESOURCES_REVISION=634f9d0df767c8181e8e80c4c96c4a5052d3c0d0
ARG BERT_REVISION=8f23c25b06e129b6c986331a13d8d025a92cf0ea

ENV HF_HUB_OFFLINE=1 \
	TRANSFORMERS_OFFLINE=1 \
	PIPER_VOICE_DIR=/opt/piper/voices \
	PIPER_DATA_DIR=/opt/piper/data

RUN printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\n' "$DEBIAN_SNAPSHOT" >/etc/apt/sources.list \
	&& rm -f /etc/apt/sources.list.d/*.sources \
	&& apt-get update \
	&& apt-get install -y --no-install-recommends \
		ca-certificates=20230311+deb12u1 \
		curl=7.88.1-10+deb12u15 \
		ffmpeg=7:5.1.9-0+deb12u1 \
		fonts-dejavu-core=2.37-6 \
		fonts-freefont-ttf=20120503-10 \
		fonts-noto-cjk=1:20220127+repack1-1 \
		libgomp1=12.2.0-14+deb12u1 \
		python3=3.11.2-1+b1 \
		python3-fonttools=4.38.0-1+deb12u1 \
		python3-pil=9.4.0-1.1+deb12u1 \
		python3-venv=3.11.2-1+b1 \
		unzip=6.0-28 \
	&& apt-get clean \
	&& rm -rf /var/lib/apt/lists

COPY requirements.txt /usr/local/share/piper-requirements.txt
RUN python3 -m venv /opt/piper/venv \
	&& /opt/piper/venv/bin/pip install --no-cache-dir --disable-pip-version-check \
		-r /usr/local/share/piper-requirements.txt

# The English voice is self-contained. The Mandarin voice's pinyin tables ship
# in the g2pW wheel and the g2pW model comes in its own archive; both land in
# the directory Piper reads as g2pW/ under its data directory.
RUN mkdir -p "$PIPER_VOICE_DIR" "$PIPER_DATA_DIR/g2pW" \
	&& curl -fsSL "https://huggingface.co/rhasspy/piper-voices/resolve/$VOICES_REVISION/en/en_US/ljspeech/medium/en_US-ljspeech-medium.onnx" -o "$PIPER_VOICE_DIR/en_US-ljspeech-medium.onnx" \
	&& curl -fsSL "https://huggingface.co/rhasspy/piper-voices/resolve/$VOICES_REVISION/en/en_US/ljspeech/medium/en_US-ljspeech-medium.onnx.json" -o "$PIPER_VOICE_DIR/en_US-ljspeech-medium.onnx.json" \
	&& curl -fsSL "https://huggingface.co/rhasspy/piper-voices/resolve/$VOICES_REVISION/zh/zh_CN/chaowen/medium/zh_CN-chaowen-medium.onnx" -o "$PIPER_VOICE_DIR/zh_CN-chaowen-medium.onnx" \
	&& curl -fsSL "https://huggingface.co/rhasspy/piper-voices/resolve/$VOICES_REVISION/zh/zh_CN/chaowen/medium/zh_CN-chaowen-medium.onnx.json" -o "$PIPER_VOICE_DIR/zh_CN-chaowen-medium.onnx.json" \
	&& curl -fsSL "https://huggingface.co/datasets/rhasspy/piper-checkpoints/resolve/$RESOURCES_REVISION/zh/zh_CN/_resources/g2pw.tar.gz" -o /tmp/g2pw.tar.gz \
	&& curl -fsSL "https://files.pythonhosted.org/packages/6c/9b/36aa8e799bc0834acc18f73f11c1740ec17b75b532743a3d83f06f4e6885/g2pw-0.1.2-py3-none-any.whl" -o /tmp/g2pw.whl \
	&& echo "6f52a751e2349abe7a76735eb09dc1875298c77ea2342ffd2fef79ff81b87f22  $PIPER_VOICE_DIR/en_US-ljspeech-medium.onnx" | sha256sum -c - \
	&& echo "141d612cc0a95ed7efc1ca936b845c2364967f2e9217c5dbfcf69fc4d6c65860  $PIPER_VOICE_DIR/en_US-ljspeech-medium.onnx.json" | sha256sum -c - \
	&& echo "83a5268616ad0aa2d3e2b67158824b5e23b24e0973473ce28859c059457b824e  $PIPER_VOICE_DIR/zh_CN-chaowen-medium.onnx" | sha256sum -c - \
	&& echo "48477042ba5f07dc1f10ac535a25f21bb6a0f9c40581d2f6d0ce5f51a1d347a6  $PIPER_VOICE_DIR/zh_CN-chaowen-medium.onnx.json" | sha256sum -c - \
	&& echo "252c6f561c11014fbb243d70aec993a816d82109887b91edcda0261ab9967060  /tmp/g2pw.tar.gz" | sha256sum -c - \
	&& echo "88e1252efbdc56fe7efef6368266129628926afac2797f87cb5a059ce4b3ff65  /tmp/g2pw.whl" | sha256sum -c - \
	&& tar -xzf /tmp/g2pw.tar.gz -C "$PIPER_DATA_DIR/g2pW" \
	&& unzip -j -q /tmp/g2pw.whl 'g2pw/bert-base-chinese_s2t_dict.txt' 'g2pw/bopomofo_to_pinyin_wo_tune_dict.json' 'g2pw/char_bopomofo_dict.json' -d "$PIPER_DATA_DIR/g2pW" \
	&& sed -i "s|^model_source = 'bert-base-chinese'|model_source = '/opt/piper/bert-base-chinese'|" "$PIPER_DATA_DIR/g2pW/config.py" \
	&& rm -f /tmp/g2pw.tar.gz /tmp/g2pw.whl

# The Mandarin phonemizer tokenizes with bert-base-chinese. Its vocabulary is
# downloaded here from the pinned revision and read from disk, so the renderer
# needs no network (it runs with --network none) and no model cache.
RUN mkdir -p /opt/piper/bert-base-chinese \
	&& curl -fsSL "https://huggingface.co/bert-base-chinese/resolve/$BERT_REVISION/vocab.txt" -o /opt/piper/bert-base-chinese/vocab.txt \
	&& curl -fsSL "https://huggingface.co/bert-base-chinese/resolve/$BERT_REVISION/tokenizer_config.json" -o /opt/piper/bert-base-chinese/tokenizer_config.json \
	&& echo "45bbac6b341c319adc98a532532882e91a9cefc0329aa57bac9ae761c27b291c  /opt/piper/bert-base-chinese/vocab.txt" | sha256sum -c - \
	&& echo "0f6d13e6f4da6f9e24f22ada6bc3be571123d858d7c0c05a8a7cd55a9c23c2e8  /opt/piper/bert-base-chinese/tokenizer_config.json" | sha256sum -c - \
	&& chmod -R a+rX /opt/piper

COPY render.py /usr/local/bin/render.py

ENTRYPOINT ["python3", "/usr/local/bin/render.py"]

# The renderer of the demo: it composites the frames and mixes the narration
# files the narration target wrote. Nothing but Docker runs on the host, and no
# network is used at render time.
#
# Every tool is pinned. The Debian packages come from a snapshot.debian.org
# timestamp, so apt resolves the same versions on every build; a base image
# digest alone would not pin them, because the tag's apt sources move.
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

ARG DEBIAN_SNAPSHOT=20261201T000000Z
RUN printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\n' "$DEBIAN_SNAPSHOT" >/etc/apt/sources.list \
	&& rm -f /etc/apt/sources.list.d/*.sources \
	&& apt-get update \
	&& apt-get install -y --no-install-recommends \
		ca-certificates=20230311+deb12u1 \
		ffmpeg=7:5.1.9-0+deb12u1 \
		fonts-dejavu-core=2.37-6 \
		fonts-noto-cjk=1:20220127+repack1-1 \
		fonts-symbola=2.60-1.1 \
		python3=3.11.2-1+b1 \
		python3-fonttools=4.38.0-1+deb12u1 \
		python3-pil=9.4.0-1.1+deb12u1 \
	&& apt-get clean \
	&& rm -rf /var/lib/apt/lists

COPY render.py /usr/local/bin/render.py

ENTRYPOINT ["python3", "/usr/local/bin/render.py"]

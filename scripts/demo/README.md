# The demo recorder

`make demo` records two real Claude Code sessions against a stub model and
renders the result as a GIF, an MP4 with narration, and a poster, in English and
in Chinese. It is not part of `make check`. It needs Docker, a network for the
first image build, and about 10 minutes on a first run.

The files land in `.tmp/demo` unless `DEMO_OUT` names another directory. The
containers, images and run directory are removed after a successful run unless
`DEMO_KEEP=1` is set.

## What it needs

- Docker with Compose v2.
- Network access on the first build: the host image installs Claude Code, and
  the renderer image downloads the two voices and the Mandarin phonemizer's
  assets from pinned revisions.
- No Anthropic credential, no account and no network during the recording. The
  sessions talk to a stub model on loopback inside each container.

## How a run works

`storyboard.yaml` is the script. Each scene carries its length, its caption and
narration in both languages, the inputs typed into a session, and the replies
the stub replays. A terminal scene's caption reads that scene's narration
verbatim, drawn at the standard size in at most two lines per screen. A caption
that does not fit two lines at that size is split into screens at sentence
boundaries, each timed to its narration, so no caption shrinks. `compose.yaml`
defines the two hosts, `web-server` and
`api-server`, on an internal network; the recorder reads the addresses Docker
assigned them, writes each Broker's configuration, and then releases the hosts
to start. The agents begin with no topic, so they cannot see each other; the
topic scene has both of them join `checkout-503`, and the recorder checks from
Alice's first `list_agents` result that Bob was invisible before the join.

The recorder builds the `peers` binary and the stub model, starts a tmux session
on each host, and drives the scenes by waiting for the screens they produce
rather than by fixed offsets. It captures both panes at 10 fps with
`capture-pane`, which keeps the cursor's visibility and the background of
trailing spaces, so a user message's highlight spans the whole pane.

The renderer draws the title and outro cards, the two panes with their headers,
the caption band, the status bar and the fast-forward badge, synthesises the
narration, and encodes the files. A scene is as long as its content and its
natural-rate narration need; a line that would run past its scene lengthens the
scene instead of being sped up. Where a recorded wait is played faster, the
badge marks exactly that stretch, and nothing else carries it. Time left over
after the recorded stretch holds the last frame. A caption is drawn at the
standard 28 px and never shrinks: a screen that does not fit two lines stops the
render naming the scene and language, because the storyboard needs splitting.

Every time on screen comes from the run's real clock. The checkout and orders
logs are written as the recording runs, and the orders config's modification
time is stamped `1 h 43 min` before the run, the interval the original showed.
Claude Code, the Brokers and the peers MCP servers are the real programs; the
model is `test/realagent/stubmodel`, which replays the tool calls and the reply
text the storyboard gives.

## Files

| Path | What it is |
|---|---|
| `storyboard.yaml` | The scenes, overlay texts, typed inputs and replayed replies |
| `compose.yaml` | The two hosts and their internal network |
| `Dockerfile`, `entrypoint.sh` | The host image: Claude Code, tmux, the Broker, the stub and the demo services |
| `orders.py`, `orders/config.yaml` | The failing orders service and its root-owned config |
| `checkout.py` | The checkout client that logs the 503 pattern |
| `recorder/` | Drives the sessions and captures the panes |
| `renderer/` | Composites the frames, synthesises the narration, encodes the files |

## Isolation

The network is `internal: true`, so the two containers reach nothing outside
themselves. Each service drops `NET_RAW`, the renderer runs with
`--network none`, and no fixed subnet is used: Docker assigns the addresses,
which the recording shows in the pane headers.

## Narration

The narration is synthesised offline with Piper at the voice's natural rate; no
line is time-compressed or sped up. Each language has one pinned male voice; a
line that runs past its scene lengthens the scene rather than overlapping the
next one.

| Component | Version | License |
|---|---|---|
| piper-tts | 1.9.1 | GPL-3.0-or-later |
| g2pW (Mandarin pinyin) | 0.1.2 | Apache-2.0 |
| bert-base-chinese (Mandarin tokenizer) | pinned revision | Apache-2.0 |
| `en_US-joe-medium` voice (male) | pinned revision | Joe dataset, CC0 |
| `zh_CN-chaowen-medium` voice (male) | pinned revision | Chaowen dataset, CC0 |

The renderer image pins the voices' Hugging Face revisions and checks each
downloaded file against its SHA-256 before use.

## Outputs

For each language the run writes `demo-<lang>.gif` (1200x756, looped, every
frame shown 1.5 times as long as in the MP4, the storyboard's `gif_slowdown`),
`demo-<lang>.mp4` (1458x918, 15 fps, H.264 with a mono AAC narration track) and
`demo-poster-<lang>.jpg` (1458x918, the title card). The GIF's fast-forward
badge names the speed the stretch plays at relative to real time after the
slowdown (the video's speed divided by `gif_slowdown`, one decimal, such as
`fast-forward 1.3x`), and a stretch at or below 1x carries none; the MP4 keeps
its plain badge and timing.

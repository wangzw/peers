#!/usr/bin/env python3
"""Composite the demo's frames, synthesise the narration and encode the outputs.

The recorder writes the frames the two terminals showed as ANSI text and a
timeline that places them in time. This renderer draws the title card, the two
panes with their headers, the caption band, the fast-forward badge and the
status bar from the storyboard, and produces the GIF, the MP4 and the poster
for each language.

The layout follows the 2026-11-22 recording: the left pane is a 75 by 38
terminal and the right one 74 by 38, each drawn from its top-left corner, the
caption band spans the full width above the status bar, and the title and outro
cards use the measured type sizes. The narration files are prepared ahead by the
narration target; this renderer only mixes them, so a line that runs past its
scene stops the render instead of pushing later lines back.
"""

import argparse
import bisect
import json
import re
import shutil
import subprocess
import sys
import tempfile
import wave
from pathlib import Path

from fontTools.ttLib import TTFont
from PIL import Image, ImageDraw, ImageFont

CARD_BG = (27, 42, 67)
TERM_BG = (38, 39, 34)
TEXT = (250, 250, 250)
SUBTITLE = (196, 210, 230)
HEADER = (130, 131, 126)
RULE = (125, 126, 122)
STATUS = (186, 186, 186)
BLACK = (0, 0, 0)

DEJAVU_BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
DEJAVU_MONO = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"
DEJAVU_MONO_BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf"
SYMBOLA = "/usr/share/fonts/truetype/ancient-scripts/Symbola_hint.ttf"
NOTO_BOLD = "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc"

# The terminal grid of one pane and the layout measured from the recording. At
# the MP4's size a cell is 9.6 px wide and 22.4 px tall, the left pane's column
# 0 starts at x 9.6, the right pane's at x 739.2, and row 0 starts at y 33, so
# the 38 rows end at the status bar. The left pane is 75 columns and the right
# 74: the recording drew the right pane one column narrower, so its body wraps a
# word earlier and its header rule and message band stop at about x 1450.
LEFT_COLS = 75
RIGHT_COLS = 74
ROWS = 38
LEFT_X = 9.6
RIGHT_X = 739.2
CELL_W = 9.6
ROW_H = 22.4
GRID_TOP = 33
HEADER_Y = 21
HEADER_TEXT_X = 28.8
CAPTION_TOP = 806
CAPTION_BOTTOM = 884
CAPTION_MAX_WIDTH = 1205
CAPTION_SIZE = 28
CAPTION_MAX_LINES = 2
DEFAULT_GIF_SLOWDOWN = 1.5
# GIF frame delays are stored in centiseconds, so the concat demuxer lays the
# frames out on a 10 ms grid; a 10 fps grid would round a slowed 150 ms frame to
# 100 or 200 ms and break the 1.5x factor frame by frame.
GIF_TIME_GRID_FPS = 100
STATUS_TOP = 884
STATUS_HEIGHT = 23
SEPARATOR_X = RIGHT_X - 5.2

# The default terminal colors, and the 16 ANSI ones, tuned for the demo's look.
ANSI16 = [
    (46, 46, 42), (200, 90, 80), (130, 170, 90), (200, 170, 80),
    (110, 150, 200), (180, 120, 180), (100, 175, 175), (200, 200, 190),
    (110, 110, 100), (235, 120, 110), (160, 205, 110), (235, 205, 110),
    (140, 185, 235), (215, 150, 215), (130, 210, 210), (245, 245, 240),
]
DEFAULT_FG = (245, 246, 242)
DEFAULT_BG = TERM_BG


class Cell:
    __slots__ = ("ch", "fg", "bg", "bold", "reverse")

    def __init__(self, ch=" ", fg=DEFAULT_FG, bg=DEFAULT_BG, bold=False, reverse=False):
        self.ch = ch
        self.fg = fg
        self.bg = bg
        self.bold = bold
        self.reverse = reverse


def xterm256(n):
    if n < 16:
        return ANSI16[n]
    if n < 232:
        n -= 16
        r, g, b = n // 36, (n % 36) // 6, n % 6
        step = lambda v: 0 if v == 0 else 55 + 40 * v  # noqa: E731
        return (step(r), step(g), step(b))
    grey = 8 + (n - 232) * 10
    return (grey, grey, grey)


def apply_sgr(params, state):
    values = [int(v) if v else 0 for v in params.split(";")] if params else [0]
    i = 0
    while i < len(values):
        v = values[i]
        if v == 0:
            state.update(fg=DEFAULT_FG, bg=DEFAULT_BG, bold=False, reverse=False)
        elif v == 1:
            state["bold"] = True
        elif v == 22:
            state["bold"] = False
        elif 30 <= v <= 37:
            state["fg"] = ANSI16[v - 30]
        elif v == 39:
            state["fg"] = DEFAULT_FG
        elif 40 <= v <= 47:
            state["bg"] = ANSI16[v - 40]
        elif v == 49:
            state["bg"] = DEFAULT_BG
        elif 90 <= v <= 97:
            state["fg"] = ANSI16[8 + v - 90]
        elif 100 <= v <= 107:
            state["bg"] = ANSI16[8 + v - 100]
        elif v == 7:
            state["reverse"] = True
        elif v == 27:
            state["reverse"] = False
        elif v in (38, 48) and i + 1 < len(values):
            kind = values[i + 1]
            if kind == 5 and i + 2 < len(values):
                color = xterm256(values[i + 2])
                state["fg" if v == 38 else "bg"] = color
                i += 2
            elif kind == 2 and i + 4 < len(values):
                color = (values[i + 2], values[i + 3], values[i + 4])
                state["fg" if v == 38 else "bg"] = color
                i += 4
        i += 1


def parse_ansi(text, cols):
    screen = [[Cell() for _ in range(cols)] for _ in range(ROWS)]
    state = {"fg": DEFAULT_FG, "bg": DEFAULT_BG, "bold": False, "reverse": False}
    row = col = 0
    i = 0
    length = len(text)
    while i < length:
        ch = text[i]
        if ch == "\x1b":
            if i + 1 < length and text[i + 1] == "[":
                j = i + 2
                while j < length and not ("@" <= text[j] <= "~"):
                    j += 1
                if j >= length:
                    break
                params, final = text[i + 2:j], text[j]
                if final == "m":
                    apply_sgr(params, state)
                elif final in "Hf":
                    parts = [p for p in params.split(";") if p]
                    row = max(0, int(parts[0]) - 1) if parts else 0
                    col = max(0, int(parts[1]) - 1) if len(parts) > 1 else 0
                elif final == "J":
                    screen = [[Cell() for _ in range(cols)] for _ in range(ROWS)]
                elif final == "K":
                    if 0 <= row < ROWS:
                        for c in range(col, cols):
                            screen[row][c] = Cell(fg=state["fg"], bg=state["bg"])
                i = j + 1
                continue
            if i + 1 < length and text[i + 1] == "(":
                i += 3
                continue
            i += 2
            continue
        if ch == "\n":
            row, col = row + 1, 0
            i += 1
            continue
        if ch == "\r":
            col = 0
            i += 1
            continue
        if 0 <= row < ROWS and 0 <= col < cols:
            screen[row][col] = Cell(
                ch, state["fg"], state["bg"], state["bold"], state["reverse"]
            )
        col += 1
        i += 1
    return screen


def codepoints(path, index=0):
    font = TTFont(path, fontNumber=index)
    return set(font.getBestCmap() or {})


def cjk_face(path):
    """The index of the Simplified Chinese face in the Noto CJK collection."""
    for index in range(10):
        try:
            font = TTFont(path, fontNumber=index)
        except Exception:
            break
        name = font["name"].getDebugName(1) or ""
        if "SC" in name:
            return index
    return 0


NOTO_INDEX = cjk_face(NOTO_BOLD)


class Fonts:
    """The card and terminal fonts, with a fallback for glyphs the terminal font
    lacks (such as the pause sign in the footer)."""

    def __init__(self):
        self.bold = ImageFont.truetype(DEJAVU_BOLD, 55)
        self.subtitle = ImageFont.truetype(DEJAVU_BOLD, 34)
        self.badge = ImageFont.truetype(DEJAVU_BOLD, 18)
        self.badge_cjk = ImageFont.truetype(NOTO_BOLD, 18, index=NOTO_INDEX)
        self.status = ImageFont.truetype(DEJAVU_MONO, 16)
        self.term = ImageFont.truetype(DEJAVU_MONO, 16)
        self.term_bold = ImageFont.truetype(DEJAVU_MONO_BOLD, 16)
        self.outro = ImageFont.truetype(DEJAVU_BOLD, 120)
        self.outro_url = ImageFont.truetype(DEJAVU_BOLD, 47)
        self.cjk = ImageFont.truetype(NOTO_BOLD, 61, index=NOTO_INDEX)
        self.cjk_subtitle = ImageFont.truetype(NOTO_BOLD, 38, index=NOTO_INDEX)
        self.mono_cmap = codepoints(DEJAVU_MONO)
        # Symbola carries the pause sign and the spinner marks the terminal
        # font lacks; it is the symbol fallback before the CJK font.
        self.fallback = ImageFont.truetype(SYMBOLA, 16)
        self.fallback_bold = self.fallback
        self.fallback_cmap = codepoints(SYMBOLA)
        self.cjk_term = ImageFont.truetype(NOTO_BOLD, 16, index=NOTO_INDEX)
        self.cjk_term_cmap = codepoints(NOTO_BOLD, NOTO_INDEX)
        if 0x23F8 not in self.fallback_cmap:
            raise SystemExit("the terminal fallback font has no U+23F8 pause sign")
        self._choice = {}
        self._caption = {}

    def title(self, lang):
        return self.cjk if lang == "zh" else self.bold

    def subtitle_font(self, lang):
        return self.cjk_subtitle if lang == "zh" else self.subtitle

    def caption_metrics(self, lines, lang, scene_id=None):
        """The caption font at the standard 28 px, and that size.

        Captions do not shrink. A caption that does not fit two lines at this
        size is split into timed screens in the storyboard instead, so a screen
        that uses more than two lines or runs past the band stops the render
        naming the scene and language, rather than quietly drawing smaller
        text."""
        where = f"scene {scene_id} {lang} caption" if scene_id is not None else f"{lang} caption"
        if not lines:
            raise SystemExit(f"{where} has an empty screen; the storyboard needs a screen with lines")
        if len(lines) > CAPTION_MAX_LINES:
            raise SystemExit(
                f"{where} screen has {len(lines)} lines and at most "
                f"{CAPTION_MAX_LINES} fit at {CAPTION_SIZE} px; split it into timed "
                f"screens instead of shrinking: {lines!r}"
            )
        key = lang
        font = self._caption.get(key)
        if font is None:
            font = ImageFont.truetype(NOTO_BOLD, CAPTION_SIZE, index=NOTO_INDEX) if lang == "zh" \
                else ImageFont.truetype(DEJAVU_BOLD, CAPTION_SIZE)
            self._caption[key] = font
        width = max((font.getlength(line) for line in lines), default=0.0)
        if width > CAPTION_MAX_WIDTH:
            raise SystemExit(
                f"{where} line is {width:.1f} px wide, past the band's "
                f"{CAPTION_MAX_WIDTH} px at {CAPTION_SIZE} px; split it into timed "
                f"screens instead of shrinking: {lines!r}"
            )
        return font, CAPTION_SIZE

    def term_font(self, ch, bold):
        """The font that has ch: the terminal font, else a symbol fallback, else
        the CJK font."""
        key = (ch, bold)
        font = self._choice.get(key)
        if font is not None:
            return font
        code = ord(ch)
        if code in self.mono_cmap:
            font = self.term_bold if bold else self.term
        elif code in self.fallback_cmap:
            font = self.fallback_bold if bold else self.fallback
        elif code in self.cjk_term_cmap:
            font = self.cjk_term
        else:
            font = self.fallback_bold if bold else self.fallback
        self._choice[key] = font
        return font


def draw_block(draw, ch, x, y, w, h, color):
    """Draw one U+2580-U+259F block character as rectangles, so the mascot's
    pixel art keeps its shape instead of breaking into missing-glyph boxes."""
    code = ord(ch)
    left, top = x, y
    right, bottom = x + w, y + h

    def rect(x0, y0, x1, y1):
        draw.rectangle([left + x0 * w, top + y0 * h, left + x1 * w, top + y1 * h], fill=color)

    if code == 0x2580:  # upper half
        rect(0, 0, 1, 0.5)
    elif 0x2581 <= code <= 0x2588:  # lower eighths
        n = code - 0x2580
        rect(0, 1 - n / 8, 1, 1)
    elif 0x2589 <= code <= 0x258F:  # left eighths
        n = 0x2590 - code
        rect(0, 0, n / 8, 1)
    elif code == 0x2590:  # right half
        rect(0.5, 0, 1, 1)
    elif code == 0x2591:  # light shade
        _shade(draw, x, y, w, h, color, 1)
    elif code == 0x2592:  # medium shade
        _shade(draw, x, y, w, h, color, 2)
    elif code == 0x2593:  # dark shade
        _shade(draw, x, y, w, h, color, 3)
    elif code == 0x2594:  # upper one eighth
        rect(0, 0, 1, 0.125)
    elif code == 0x2595:  # right one eighth
        rect(0.875, 0, 1, 1)
    elif code in (0x2596, 0x2597, 0x2598, 0x2599, 0x259A, 0x259B, 0x259C, 0x259D, 0x259E, 0x259F):
        quadrants = {
            0x2596: (0, 1),             # lower left
            0x2597: (1, 1),             # lower right
            0x2598: (0, 0),             # upper left
            0x2599: (0, 0, 0, 1, 1, 1),  # all but upper right
            0x259A: (0, 0, 1, 1),        # upper left and lower right
            0x259B: (0, 0, 1, 0, 0, 1),  # all but lower right
            0x259C: (0, 0, 1, 0, 1, 1),  # all but lower left
            0x259D: (1, 0),             # upper right
            0x259E: (1, 0, 0, 1),        # upper right and lower left
            0x259F: (1, 0, 1, 1, 0, 1),  # all but upper left
        }
        pts = quadrants[code]
        for i in range(0, len(pts), 2):
            qx, qy = pts[i], pts[i + 1]
            rect(qx * 0.5, qy * 0.5, qx * 0.5 + 0.5, qy * 0.5 + 0.5)


def _shade(draw, x, y, w, h, color, level):
    step = 2
    for dy in range(0, int(h), step):
        for dx in range(0, int(w), step):
            on = ((dx // step + dy // step) % 4) < level
            if on:
                draw.rectangle([x + dx, y + dy, x + dx + step - 1, y + dy + step - 1], fill=color)


def draw_centered(draw, lines, font, fill, center_x, top, line_height):
    for i, line in enumerate(lines):
        draw.text((center_x, top + i * line_height + line_height / 2), line,
                  font=font, fill=fill, anchor="mm")


def render_title_card(scene, lang, fonts, size):
    width, height = size
    img = Image.new("RGB", size, CARD_BG)
    draw = ImageDraw.Draw(img)
    title = scene["title"][lang]
    subtitle = scene["subtitle"][lang]
    # The Chinese card is set about a tenth larger than the English one, the
    # growth the comparison against the recording asked for.
    title_h = 79 if lang == "zh" else 70
    subtitle_h = 49 if lang == "zh" else 45
    subtitle_gap = 138 if lang == "zh" else 162
    title_top = 280 - len(title) * title_h / 2
    draw_centered(draw, title, fonts.title(lang), TEXT, width / 2, title_top, title_h)
    subtitle_top = title_top + len(title) * title_h + subtitle_gap
    draw_centered(draw, subtitle, fonts.subtitle_font(lang), SUBTITLE,
                  width / 2, subtitle_top, subtitle_h)
    return img


def render_outro_card(scene, fonts, size):
    width, height = size
    img = Image.new("RGB", size, CARD_BG)
    draw = ImageDraw.Draw(img)
    lines = scene["text"]
    draw.text((width / 2, 385), lines[0], font=fonts.outro, fill=TEXT, anchor="mm")
    draw.text((width / 2, 598), lines[1], font=fonts.outro_url, fill=TEXT, anchor="mm")
    return img


def render_pane(draw, ansi, host, x0, x1, cursor, fonts, cols):
    """Draw one pane: its header rule, its terminal grid and, when the
    application left the hardware cursor visible, that cursor."""
    header = f"{host['hostname']} · {host['ip']} · agent {host['agent']}"
    draw.line([(x0, HEADER_Y), (x1, HEADER_Y)], fill=RULE, width=1)
    text_x = x0 + HEADER_TEXT_X
    text_w = draw.textlength(header, font=fonts.term)
    draw.rectangle([text_x - 6, HEADER_Y - 12, text_x + text_w + 6, HEADER_Y + 13], fill=TERM_BG)
    draw.text((text_x, HEADER_Y - 9), header, font=fonts.term, fill=HEADER)

    screen = parse_ansi(ansi, cols)
    for r in range(ROWS):
        cells = screen[r]
        y = GRID_TOP + r * ROW_H
        # Fill a run of cells that share an effective background. Reverse video
        # swaps the colours first, so a reverse space paints a full block and a
        # user message's highlight reaches the pane's edge.
        start = 0
        while start < cols:
            bg = effective(cells[start])[1]
            end = start
            while end < cols and effective(cells[end])[1] == bg:
                end += 1
            if bg != TERM_BG:
                draw.rectangle([x0 + start * CELL_W, y, x0 + end * CELL_W, y + ROW_H], fill=bg)
            start = end
        for c in range(cols):
            cell = cells[c]
            if cell.ch == " ":
                continue
            fg = effective(cell)[0]
            x = x0 + c * CELL_W
            if 0x2580 <= ord(cell.ch) <= 0x259F:
                draw_block(draw, cell.ch, x, y, CELL_W, ROW_H, fg)
                continue
            font = fonts.term_font(cell.ch, cell.bold)
            ascent, descent = font.getmetrics()
            ty = y + (ROW_H - (ascent + descent)) / 2
            draw.text((x, ty), cell.ch, font=font, fill=fg)
    cx, cy, visible = cursor
    if visible and 0 <= cx < cols and 0 <= cy < ROWS:
        x = x0 + cx * CELL_W
        y = GRID_TOP + cy * ROW_H
        draw.rectangle([x, y, x + CELL_W, y + ROW_H], fill=(205, 205, 195))


def effective(cell):
    """The foreground and background a cell shows after reverse video."""
    if cell.reverse:
        return cell.bg, cell.fg
    return cell.fg, cell.bg


def render_terminals(storyboard, left, right, cursors, fonts, size):
    width, height = size
    img = Image.new("RGB", size, TERM_BG)
    draw = ImageDraw.Draw(img)
    # The left header rule runs to the separator, where it meets the vertical
    # line as a ┬, and the right pane's rule carries on from there; a pane's
    # body is drawn at its own width.
    render_pane(draw, left, storyboard["hosts"]["left"], LEFT_X, RIGHT_X,
                cursors[0], fonts, LEFT_COLS)
    render_pane(draw, right, storyboard["hosts"]["right"], RIGHT_X, RIGHT_X + RIGHT_COLS * CELL_W,
                cursors[1], fonts, RIGHT_COLS)
    # The junction where the header rules meet the dashed separator.
    draw.line([(SEPARATOR_X, HEADER_Y), (SEPARATOR_X, HEADER_Y + 9)], fill=RULE, width=1)
    # The dashed separator: 19 px dashes with 4 px gaps, measured from the
    # recording.
    y = HEADER_Y + 9
    while y < STATUS_TOP:
        draw.line([(SEPARATOR_X, y), (SEPARATOR_X, min(y + 19, STATUS_TOP))], fill=RULE, width=1)
        y += 23
    return img


def caption_at(screens, rel_ms):
    """The lines of the screen shown at rel_ms: the last screen at or before it.
    The storyboard keeps the first screen at 0 ms and the times increasing."""
    lines = screens[0]["lines"]
    for screen in screens:
        if rel_ms >= screen["at_ms"]:
            lines = screen["lines"]
    return lines


def check_caption_screens(screens, lang, scene_id, duration_ms, fonts):
    """The renderer's self-check of one scene's caption in one language.

    Captions never shrink. Every screen must fit two lines at the standard size,
    the first must start at 0 ms (where the narration begins), the later ones in
    order and inside the scene. A storyboard that breaks one of these stops the
    render naming the scene and language, because the caption needs splitting
    into screens, not shrinking."""
    if not screens:
        raise SystemExit(f"scene {scene_id} {lang} has no caption screens")
    last = -1
    for screen in screens:
        at_ms = screen["at_ms"]
        if last < 0 and at_ms != 0:
            raise SystemExit(
                f"scene {scene_id} {lang} caption starts at {at_ms}ms, want 0; "
                "the first screen shows from the scene's start"
            )
        if at_ms <= last:
            raise SystemExit(
                f"scene {scene_id} {lang} caption screens are out of order at {at_ms}ms; "
                "each screen must start after the one before it"
            )
        if at_ms >= duration_ms:
            raise SystemExit(
                f"scene {scene_id} {lang} caption screen starts at {at_ms}ms, past "
                f"the scene's {duration_ms}ms"
            )
        fonts.caption_metrics(screen["lines"], lang, scene_id)
        last = at_ms


def draw_caption(img, caption, lang, fonts, scene_id):
    draw = ImageDraw.Draw(img, "RGBA")
    width, _ = img.size
    # The band is the recording's overlay: about (14, 17, 19) at 59 percent,
    # which darkens the terminal background to (24, 26, 25) and white text to
    # (109, 111, 110).
    draw.rectangle([0, CAPTION_TOP, width, CAPTION_BOTTOM], fill=(14, 17, 19, 150))
    font, _ = fonts.caption_metrics(caption, lang, scene_id)
    # Chinese uses a 33 px line height so a two-line caption's lines do not
    # touch; English uses 30 px. The recording set the text two pixels higher
    # in English and four higher in Chinese, so the band's centre moves with it.
    line_h = 33 if lang == "zh" else 30
    lift = 4 if lang == "zh" else 2
    top = CAPTION_TOP + (CAPTION_BOTTOM - CAPTION_TOP - len(caption) * line_h) / 2 - lift
    draw_centered(draw, caption, font, TEXT, width / 2, top, line_h)


def draw_status(img, storyboard, scene, rel_ms, fonts):
    draw = ImageDraw.Draw(img)
    width, _ = img.size
    # The band runs from the grid's left edge (x 9.6) to its right edge minus
    # the 8.4 px canvas padding (x 1449.6), as the recording's does.
    draw.rectangle([LEFT_X, STATUS_TOP, width - 8.4, STATUS_TOP + STATUS_HEIGHT], fill=(46, 46, 46))
    left_key = scene["status_left"]
    for change in scene.get("status_changes") or []:
        if rel_ms >= change["at_ms"]:
            left_key = change["left"]
    left = storyboard["status"]["left"][left_key]
    right = storyboard["status"]["right"]
    draw.text((LEFT_X + CELL_W, STATUS_TOP + 2), left, font=fonts.status, fill=STATUS)
    w = draw.textlength(right, font=fonts.status)
    draw.text((width - 18 - w, STATUS_TOP + 2), right, font=fonts.status, fill=STATUS)


class SceneClock:
    """Maps a scene's output time to the recorded screen time.

    A stretch where either session was working plays at the speed that fits the
    recorded span into the scene's length, never slower than the storyboard's
    min_speed. Output left over after the recorded stretch holds the last frame.
    A scene whose pacing is "realtime" bypasses this clock and plays at 1x.
    """

    def __init__(self, span, frames, duration_ms, min_speed):
        self.min_speed = min_speed
        self.start = span["start_ms"]
        end = span["end_ms"]
        within = [f for f in frames if self.start <= f["t_ms"] < end]
        bounds = [self.start]
        for frame in within:
            if frame["t_ms"] > bounds[-1]:
                bounds.append(frame["t_ms"])
        bounds.append(max(end, bounds[-1] + 1))
        self.bounds = bounds
        self.working = []
        active = working = 0
        for index in range(len(bounds) - 1):
            frame = frame_source(within, bounds[index])
            flag = bool(frame and frame.get("working"))
            if index == 0 and frame is None and within:
                flag = bool(within[0].get("working"))
            self.working.append(flag)
            gap = bounds[index + 1] - bounds[index]
            if flag:
                working += gap
            else:
                active += gap
        room = duration_ms - active
        rate = working / room if working > 0 and room > 0 else min_speed
        self.speed = max(self.min_speed, rate)
        self.cumulative = [0]
        for index in range(len(bounds) - 1):
            gap = bounds[index + 1] - bounds[index]
            if self.working[index]:
                gap /= self.speed
            self.cumulative.append(self.cumulative[-1] + gap)
        self.real = self.cumulative[-1]

    def real_at(self, output_ms):
        if output_ms <= 0:
            return self.bounds[0]
        if output_ms >= self.real:
            return self.bounds[-1]
        index = bisect.bisect_right(self.cumulative, output_ms) - 1
        span = self.cumulative[index + 1] - self.cumulative[index]
        fraction = (output_ms - self.cumulative[index]) / span if span > 0 else 0
        return self.bounds[index] + fraction * (self.bounds[index + 1] - self.bounds[index])

    def compressed(self, output_ms):
        """Whether this output frame shows a working stretch played at the
        storyboard's min_speed or faster. A stretch this clock does not speed up
        never earns the badge."""
        if output_ms >= self.real:
            return False
        index = bisect.bisect_right(self.cumulative, output_ms) - 1
        return self.working[index] and self.speed >= self.min_speed


def draw_badge(img, text, lang, fonts):
    draw = ImageDraw.Draw(img, "RGBA")
    width, _ = img.size
    font = fonts.badge_cjk if lang == "zh" else fonts.badge
    tw = draw.textlength(text, font=font)
    box_w = tw + 14
    # The recording's badge box: 139 by 26 px in English, 48 by 31 px in
    # Chinese, both ending on the grid's right edge at x 1449, black at about
    # 63 percent opacity.
    right = width - 9
    top, bottom, text_y = (3, 33, 17) if lang == "zh" else (5, 30, 19)
    left = right - box_w
    draw.rectangle([left, top, right, bottom], fill=(0, 0, 0, 160))
    draw.text((left + box_w / 2, text_y), text, font=font, fill=TEXT, anchor="mm")


def scene_at(scenes, t_ms):
    start = 0
    for scene in scenes:
        end = start + scene["duration_ms"]
        if t_ms < end:
            return scene, start
        start = end
    return scenes[-1], start - scenes[-1]["duration_ms"]


def frame_source(frames, t_ms):
    chosen = None
    for frame in frames:
        if frame["t_ms"] <= t_ms:
            chosen = frame
        else:
            break
    if chosen is None:
        chosen = frames[0] if frames else None
    return chosen


def narration_events(storyboard, scenes, lang):
    """One narration event per scene that has a line, at the scene's start."""
    events = []
    start = 0
    for scene in scenes:
        if (scene.get("narration") or {}).get(lang) or scene.get("caption"):
            events.append({"start_ms": start, "scene": scene["id"]})
        start += scene["duration_ms"]
    return events


def wav_length(path):
    with wave.open(str(path), "rb") as handle:
        return handle.getnframes() * 1000 / handle.getframerate()


def build_audio(events, scenes, lang, narration_dir, duration_ms, workdir):
    if not events:
        return None
    scene_ends = {}
    start = 0
    for scene in scenes:
        scene_ends[scene["id"]] = (start, start + scene["duration_ms"])
        start += scene["duration_ms"]
    wavs = []
    previous_end = 0
    for event in events:
        path = narration_dir / f"narration-{lang}-{event['scene']}.wav"
        if not path.is_file():
            raise SystemExit(
                f"narration for scene {event['scene']} ({lang}) is missing: {path}; "
                "run the narration target first"
            )
        length_ms = wav_length(path)
        scene_start, scene_end = scene_ends[event["scene"]]
        if event["start_ms"] != scene_start:
            raise SystemExit(
                f"narration for scene {event['scene']} starts at {event['start_ms']}ms, "
                f"not at the scene start {scene_start}ms"
            )
        if event["start_ms"] + length_ms > scene_end:
            raise SystemExit(
                f"narration for scene {event['scene']} runs to "
                f"{event['start_ms'] + length_ms:.0f}ms, past its scene end {scene_end}ms"
            )
        if event["start_ms"] < previous_end:
            raise SystemExit(
                f"narration for scene {event['scene']} starts at {event['start_ms']}ms, "
                f"before the previous line ends at {previous_end:.0f}ms"
            )
        previous_end = event["start_ms"] + length_ms
        wavs.append((path, event["start_ms"]))
    args = ["ffmpeg", "-y", "-loglevel", "warning", "-threads", "4"]
    for path, _ in wavs:
        # The narration WAVs carry no channel mask; declaring that they are mono
        # keeps ffmpeg from guessing, which it otherwise warns about.
        args += ["-guess_layout_max", "0", "-i", str(path)]
    filters = []
    labels = []
    for i, (_, start_ms) in enumerate(wavs):
        filters.append(f"[{i}:a]aresample=48000,adelay={start_ms}|{start_ms}[a{i}]")
        labels.append(f"[a{i}]")
    filters.append(
        "".join(labels)
        + f"amix=inputs={len(labels)}:normalize=0:dropout_transition=0,"
        + f"apad=whole_dur={duration_ms / 1000:.3f},"
        + "aformat=sample_fmts=s16:channel_layouts=mono[out]"
    )
    soundtrack = workdir / f"narration-{lang}.flac"
    args += ["-filter_complex", ";".join(filters), "-map", "[out]",
             "-sample_fmt", "s16", "-c:a", "flac", str(soundtrack)]
    subprocess.run(args, check=True)
    return normalize_loudness(soundtrack, workdir)


def measure_loudness(path):
    """Return a track's integrated loudness and true peak, in LUFS and dBTP."""
    result = subprocess.run(
        ["ffmpeg", "-hide_banner", "-nostats", "-guess_layout_max", "0",
         "-i", str(path), "-af", "ebur128=peak=true", "-f", "null", "-"],
        capture_output=True, text=True, check=True,
    )
    text = result.stderr
    loudness = re.findall(r"^\s+I:\s+(-?\d+(?:\.\d+)?) LUFS", text, re.M)
    peak = re.findall(r"^\s+Peak:\s+(-?\d+(?:\.\d+)?) dBFS", text, re.M)
    if not loudness or not peak:
        raise SystemExit(f"loudness measurement for {path} printed no summary")
    return float(loudness[-1]), float(peak[-1])


def normalize_loudness(src, workdir):
    """Normalise one language's narration to -16 LUFS and a safe true peak.

    The track is measured, a constant gain brings it to -16 LUFS, and a limiter
    keeps the true peak at or below -1.5 dBTP. If the limiter pulled the level
    down, the gain is corrected and applied again, so each language lands on the
    same loudness."""
    out = workdir / f"narration-{src.stem.split('-')[-1]}-normalized.flac"
    loudness, _ = measure_loudness(src)
    gain = -15.9 - loudness
    for _ in range(4):
        subprocess.run(
            ["ffmpeg", "-y", "-loglevel", "warning",
             "-i", str(src),
             "-af", f"volume={gain:.2f}dB,alimiter=limit=0.78:level=false,"
                    "aformat=sample_fmts=s16:channel_layouts=mono",
             "-sample_fmt", "s16", "-c:a", "flac", str(out)],
            check=True,
        )
        loudness, peak = measure_loudness(out)
        if -16.2 <= loudness <= -15.7 and peak <= -1.5:
            return out
        gain += -15.9 - loudness
    raise SystemExit(
        f"normalising {src} left it at {loudness:.1f} LUFS with a {peak:.1f} dBTP peak"
    )


def encode_mp4(frame_dir, soundtrack, canvas, duration_ms, out):
    args = [
        "ffmpeg", "-y", "-loglevel", "warning",
        "-threads", "4",
        "-thread_queue_size", "2048",
        "-framerate", str(canvas["mp4_fps"]),
        "-i", str(frame_dir / "mp4-%05d.png"),
    ]
    if soundtrack:
        args += ["-i", str(soundtrack)]
    args += [
        "-c:v", "libx264", "-profile:v", "high", "-pix_fmt", "yuv420p",
        "-r", str(canvas["mp4_fps"]),
    ]
    if soundtrack:
        args += ["-c:a", "aac", "-ac", "1", "-ar", "48000", "-b:a", "110k"]
    # The recording's moov precedes its mdat, so the file starts playing before
    # it has been downloaded whole.
    args += ["-movflags", "+faststart", "-t", f"{duration_ms / 1000:.3f}", str(out)]
    subprocess.run(args, check=True)


def build_palette(frames, size, out):
    """Build one 256-colour palette from a sample of the frames with Pillow.

    ffmpeg's palettegen can emit a duplicate palette entry, which it reports as
    "Duped color"; generating the palette here avoids that filter, and
    paletteuse maps the frames through the unique colours."""
    step = max(1, len(frames) // 16)
    sample = frames[::step][:16]
    images = []
    for path in sample:
        with Image.open(path) as img:
            images.append(img.convert("RGB").resize(size, Image.LANCZOS))
    width, height = size
    grid = Image.new("RGB", (width, height * len(images)))
    for index, img in enumerate(images):
        grid.paste(img, (0, index * height))
    palette = grid.quantize(colors=256, method=Image.MEDIANCUT)
    colors = palette.getpalette()
    colors = (colors + [0] * 768)[:768]
    image = Image.new("P", (16, 16))
    image.putpalette(colors)
    image.putdata(list(range(256)))
    image.save(out)


def gif_frame_ms(sped, slowdown):
    """The display time of one GIF frame: 100 ms per video frame, 200 ms when a
    working stretch skips every other frame, times the storyboard's slowdown."""
    return (200 if sped else 100) * slowdown


def gif_slowdown_from_canvas(canvas):
    """The GIF's display-time factor: the storyboard's value, or default 1.5
    when the key is absent. A non-positive factor stops the render."""
    value = canvas.get("gif_slowdown", DEFAULT_GIF_SLOWDOWN)
    if value is None:
        value = DEFAULT_GIF_SLOWDOWN
    slowdown = float(value)
    if slowdown <= 0:
        raise SystemExit(
            f"canvas.gif_slowdown is {slowdown}, want a positive display-time factor"
        )
    return slowdown


def gif_speed(video_speed, slowdown):
    """The speed a GIF stretch plays at relative to real time.

    The video already plays a compressed stretch faster than real time by
    video_speed; the GIF shows every frame slowdown times as long, so the same
    stretch plays at video_speed / slowdown."""
    if slowdown <= 0:
        raise SystemExit(f"gif_slowdown is {slowdown}, want a positive factor")
    return video_speed / slowdown


def gif_badge_text(label, video_speed, slowdown):
    """The GIF badge's text, or None where the slowed stretch plays at most 1x.

    The badge names the speed the stretch plays at in the GIF relative to real
    time, to one decimal, after the slowdown. A stretch the GIF plays at or
    below real time has nothing to fast-forward, so it carries no badge; the
    MP4's badge is unaffected and keeps its plain label."""
    speed = gif_speed(video_speed, slowdown)
    shown = f"{speed:.1f}"
    if float(shown) <= 1.0:
        return None
    return f"{label} {shown}x"


def encode_gif(frames, durations, canvas, out, workdir):
    """Encode the GIF with the concat demuxer, which keeps each frame's duration
    (200 ms while waiting is sped up, 100 ms otherwise, both multiplied by
    gif_slowdown) on the 10 ms grid a GIF delay is stored on, and a palette built
    by Pillow from a sample of the frames."""
    size = (canvas["gif_width"], canvas["gif_height"])
    palette = workdir / "gif-palette.png"
    build_palette(frames, size, palette)
    lines = ["ffconcat version 1.0"]
    for path, duration in zip(frames, durations):
        lines.append(f"file '{path}'")
        lines.append(f"option framerate {GIF_TIME_GRID_FPS}")
        lines.append(f"duration {duration / 1000:.3f}")
    list_path = workdir / "gif-frames.txt"
    list_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    args = [
        "ffmpeg", "-y", "-loglevel", "warning", "-threads", "4",
        "-f", "concat", "-safe", "0", "-i", str(list_path),
        "-i", str(palette),
        "-filter_complex",
        (
            f"[0:v]scale={canvas['gif_width']}:{canvas['gif_height']}:flags=lanczos[v];"
            "[v][1:v]paletteuse=dither=bayer:bayer_scale=5"
        ),
        "-loop", "0", "-fps_mode", "passthrough", str(out),
    ]
    subprocess.run(args, check=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--narration", required=True)
    parser.add_argument("--langs", default="en,zh")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    workdir = Path(args.workdir)
    narration_dir = Path(args.narration)
    outdir = Path(args.out)
    outdir.mkdir(parents=True, exist_ok=True)
    storyboard = json.loads((workdir / "storyboard.json").read_text())
    timeline = json.loads((workdir / "timeline.json").read_text())
    last_scene = timeline.get("last_scene", 10**9)
    scenes = [scene for scene in storyboard["scenes"] if scene["id"] <= last_scene]
    frames = timeline.get("frames") or []
    canvas = storyboard["canvas"]
    size = (canvas["width"], canvas["height"])
    fonts = Fonts()
    cache = {}
    spans = {span["id"]: span for span in timeline.get("scenes") or []}
    min_speed = float(canvas.get("min_speed", 0))
    if min_speed < 1.5:
        raise SystemExit("canvas.min_speed must be at least 1.5")
    gif_slowdown = gif_slowdown_from_canvas(canvas)

    frames_dir = Path(tempfile.mkdtemp(prefix="demo-frames-", dir=str(workdir)))
    gif_frames = frames_dir / "gif"
    mp4_frames = frames_dir / "mp4"
    gif_frames.mkdir()
    mp4_frames.mkdir()

    def draw_frame(t_ms, gif=False):
        scene, start = scene_at(draw_frame.scenes, t_ms)
        rel = t_ms - start
        if scene["kind"] == "title":
            key = ("title", scene["id"], draw_frame.lang)
            img = cache.get(key)
            if img is None:
                img = render_title_card(scene, draw_frame.lang, fonts, size)
                cache[key] = img
            return img
        if scene["kind"] == "outro":
            key = ("outro", scene["id"])
            img = cache.get(key)
            if img is None:
                img = render_outro_card(scene, fonts, size)
                cache[key] = img
            return img
        clock = draw_frame.clocks.get(scene["id"])
        if scene.get("pacing") == "realtime":
            # A realtime scene plays at 1x: output time is range time, and no
            # badge marks a compressed stretch.
            span = spans.get(scene["id"])
            base = span["start_ms"] if span else (frames[0]["t_ms"] if frames else 0)
            real = base + rel
            compressed = False
        elif clock is not None:
            real = clock.real_at(rel)
            compressed = clock.compressed(rel)
        else:
            real = rel + (frames[0]["t_ms"] if frames else 0)
            compressed = False
        source = frame_source(frames, real)
        if source is None:
            return Image.new("RGB", size, TERM_BG)
        key = (
            hash(source.get("left", "")), hash(source.get("right", "")),
            source.get("left_cursor_x"), source.get("left_cursor_y"),
            source.get("right_cursor_x"), source.get("right_cursor_y"),
            source.get("left_cursor_visible"), source.get("right_cursor_visible"),
        )
        base = cache.get(key)
        if base is None:
            base = render_terminals(
                storyboard,
                source.get("left", ""), source.get("right", ""),
                ((source.get("left_cursor_x", 0), source.get("left_cursor_y", 0),
                  source.get("left_cursor_visible", False)),
                 (source.get("right_cursor_x", 0), source.get("right_cursor_y", 0),
                  source.get("right_cursor_visible", False))),
                fonts, size,
            )
            if len(cache) > 2000:
                cache.clear()
            cache[key] = base
        img = base.copy()
        draw_caption(img, caption_at(scene["caption"][draw_frame.lang]["screens"], rel),
                     draw_frame.lang, fonts, scene["id"])
        draw_status(img, storyboard, scene, rel, fonts)
        if compressed:
            label = storyboard["badge"][draw_frame.lang]
            # The GIF is slower than the video, so its badge names the speed the
            # stretch actually plays at after the slowdown, and a stretch at or
            # below real time carries none. The MP4 keeps the plain label.
            text = gif_badge_text(label, clock.speed, draw_frame.gif_slowdown) if gif else label
            if text:
                draw_badge(img, text, draw_frame.lang, fonts)
        return img

    for lang in args.langs.split(","):
        draw_frame.lang = lang
        draw_frame.gif_slowdown = gif_slowdown
        # Each language's scenes end after its own narration; the recorded span is
        # mapped onto each length.
        lang_scenes = [
            dict(scene, duration_ms=scene.get("duration_by_lang", {}).get(lang, scene["duration_ms"]))
            for scene in scenes
        ]
        duration_ms = sum(scene["duration_ms"] for scene in lang_scenes)
        draw_frame.scenes = lang_scenes
        draw_frame.clocks = {}
        for scene in lang_scenes:
            if scene["kind"] != "terminals":
                continue
            # The renderer's self-check runs before any frame is drawn, so a
            # caption that would have to shrink stops the render here, naming
            # the scene and language, instead of failing silently later.
            caption = (scene.get("caption") or {}).get(lang)
            if not caption:
                raise SystemExit(f"scene {scene['id']} has no {lang} caption")
            check_caption_screens(
                caption["screens"], lang, scene["id"], scene["duration_ms"], fonts
            )
        for scene in lang_scenes:
            if scene["kind"] != "terminals" or scene.get("pacing") == "realtime":
                continue
            span = spans.get(scene["id"])
            draw_frame.clocks[scene["id"]] = (
                SceneClock(span, frames, scene["duration_ms"], min_speed) if span else None
            )
        lang_mp4 = frames_dir / f"mp4-{lang}"
        lang_gif = frames_dir / f"gif-{lang}"
        lang_mp4.mkdir()
        lang_gif.mkdir()
        total_mp4 = max(1, round(duration_ms * canvas["mp4_fps"] / 1000))
        for index in range(total_mp4):
            t_ms = index * 1000 / canvas["mp4_fps"]
            draw_frame(t_ms).save(lang_mp4 / f"mp4-{index:05d}.png")

        # The GIF holds every other frame while a session works, which is what
        # the recording's 200 ms frames did.
        gif_paths = []
        durations = []
        index = 0
        total_gif = max(1, round(duration_ms * canvas["fps"] / 1000))
        while index < total_gif:
            t_ms = index * 1000 / canvas["fps"]
            scene, start = scene_at(lang_scenes, t_ms)
            clock = draw_frame.clocks.get(scene["id"])
            sped = scene["kind"] == "terminals" and scene.get("pacing") != "realtime" \
                and clock is not None and clock.compressed(t_ms - start)
            img = draw_frame(t_ms, gif=True)
            path = lang_gif / f"gif-{index:05d}.png"
            img.save(path)
            gif_paths.append(path)
            # Every GIF frame shows gif_slowdown times as long as the same frame
            # does in the video.
            durations.append(gif_frame_ms(sped, gif_slowdown))
            index += 2 if sped else 1
        events = narration_events(storyboard, lang_scenes, lang)
        soundtrack = build_audio(events, lang_scenes, lang, narration_dir, duration_ms, workdir)
        mp4 = outdir / f"demo-{lang}.mp4"
        gif = outdir / f"demo-{lang}.gif"
        encode_mp4(lang_mp4, soundtrack, canvas, duration_ms, mp4)
        encode_gif(gif_paths, durations, canvas, gif, workdir)

        poster = outdir / f"demo-poster-{lang}.jpg"
        render_title_card(scenes[0], lang, fonts, size).save(poster, quality=90)
        print(json.dumps({
            "lang": lang, "gif": str(gif), "mp4": str(mp4), "poster": str(poster),
            "duration_ms": duration_ms,
        }))

    shutil.rmtree(frames_dir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

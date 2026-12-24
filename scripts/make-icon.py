#!/usr/bin/env python3
"""Regenerate hub/exe/tray + extension icon assets (AH merged-stroke mark).

Design (April, 2026-12-24): orange speech bubble, letters A and H share
one vertical stroke ( /-|-| ): A's right leg is H's left stem, and the
two letters occupy equal width cells either side of the shared stroke.
Draws with Pillow at 1024px, writes multi-size .ico + previews into
rs/hub/assets/ and extension icons into extension/icons/:
    python scripts/make-icon.py
"""
from pathlib import Path
from PIL import Image, ImageDraw

S = 1024
ORANGE = (243, 122, 31, 255)   # brand orange
WHITE = (255, 255, 255, 255)

im = Image.new("RGBA", (S, S), (0, 0, 0, 0))
d = ImageDraw.Draw(im)

# speech-bubble tail (solid, behind bubble body)
d.polygon([(205, 660), (205, 945), (445, 660)], fill=ORANGE)
# bubble body: orange outline, white interior
d.rounded_rectangle([72, 140, 952, 730], radius=155, fill=ORANGE)
d.rounded_rectangle([144, 212, 880, 658], radius=95, fill=WHITE)

# AH glyphs, equal-width cells split by the shared stroke at x=512.
# A cell centerlines 275..512, H cell 512..749 (both 237 wide).
W = 86                      # stroke width
TOP, BOT, MID = 302, 592, 447
SHARED = 512                # A right leg == H left stem
A_FOOT = 275                # A left diagonal foot (centerline)
H_RIGHT = 749               # H right stem (centerline)
# crossbar first (continuous through both letters), then stems/diagonal
d.line([(394, MID), (H_RIGHT, MID)], fill=ORANGE, width=W)
d.line([(SHARED, TOP), (A_FOOT, BOT)], fill=ORANGE, width=W)   # A diagonal
d.line([(SHARED, TOP), (SHARED, BOT)], fill=ORANGE, width=W)   # shared stem
d.line([(H_RIGHT, TOP), (H_RIGHT, BOT)], fill=ORANGE, width=W)  # H right stem
# rounded apex where diagonal meets shared stem
r = W // 2
d.ellipse([SHARED - r, TOP - r, SHARED + r, TOP + r], fill=ORANGE)

root = Path(__file__).resolve().parent.parent
assets = root / "rs" / "hub" / "assets"
sizes = [16, 20, 24, 32, 48, 64, 128, 256]
im.save(assets / "agent-bridge.ico", sizes=[(x, x) for x in sizes])
im.resize((256, 256), Image.LANCZOS).save(assets / "icon-256.png")
im.resize((32, 32), Image.LANCZOS).save(assets / "tray-preview.png")
sheet = Image.new("RGBA", (640, 160), (255, 255, 255, 255))
x = 10
for sz in [16, 24, 32, 48, 64, 128]:
    r = im.resize((sz, sz), Image.LANCZOS)
    sheet.paste(r, (x, 10), r)
    x += sz + 16
sheet.save(assets / "contact-sheet.png")

ext_icons = root / "extension" / "icons"
ext_icons.mkdir(exist_ok=True)
for sz in [16, 32, 48, 128]:
    im.resize((sz, sz), Image.LANCZOS).save(ext_icons / f"icon-{sz}.png")
print("icon assets written to", assets, "and", ext_icons)

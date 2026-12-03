"""Tiny isometric SVG engine for the Aktis architecture diagrams.

A scene is built from plates (flat slabs), blocks (cuboids), cylinders,
cables (polylines on a plane, with an arrow) and labels, all positioned in
grid units on an isometric projection. render(scene, mode) returns SVG text
in the 'dark' or 'light' palette.
"""
import math
from html import escape

COS, SIN = math.cos(math.radians(30)), 0.5
FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Helvetica Neue', Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"

PALETTES = {
    "dark": {
        "bg": "#121826", "grid": "#1a2233", "text": "#e6edf3", "muted": "#8b949e",
        "plate": "#1a2233", "plate_edge": "#334155", "cable": "#6e7681",
        "shade": (1.0, 0.62, 0.42), "face_mix": 0.30, "edge_mix": 0.0,
        "colors": {"blue": "#58a6ff", "green": "#3fb950", "teal": "#39c5cf", "amber": "#d29922",
                   "orange": "#f0883e", "pink": "#db61a2", "purple": "#bc8cff", "silver": "#c9d1d9",
                   "red": "#f85149", "gold": "#f5a623"},
    },
    "light": {
        "bg": "#ffffff", "grid": "#f0f3f6", "text": "#1f2328", "muted": "#59636e",
        "plate": "#f6f8fa", "plate_edge": "#d1d9e0", "cable": "#818b98",
        "shade": (1.0, 0.86, 0.74), "face_mix": 0.80, "edge_mix": 0.0,
        "colors": {"blue": "#0969da", "green": "#1a7f37", "teal": "#1b7c83", "amber": "#9a6700",
                   "orange": "#bc4c00", "pink": "#bf3989", "purple": "#8250df", "silver": "#59636e",
                   "red": "#cf222e", "gold": "#b7680a"},
    },
}


def _rgb(h):
    h = h.lstrip("#")
    return [int(h[i:i + 2], 16) for i in (0, 2, 4)]


def _hex(c):
    return "#" + "".join(f"{max(0, min(255, round(v))):02x}" for v in c)


def mix(a, b, t):
    """t=0 -> a, t=1 -> b"""
    ca, cb = _rgb(a), _rgb(b)
    return _hex([ca[i] + (cb[i] - ca[i]) * t for i in range(3)])


def scale(h, f):
    return _hex([v * f for v in _rgb(h)])


class Scene:
    def __init__(self, unit=26):
        self.u = unit
        self.items = []   # (layer, depth, kind, args)
        self.legend = []  # [(color, text)], drawn top-right

    # ---- primitives -------------------------------------------------------
    def plate(self, x, y, w, d, h=0.4, z=0, color=None, label=None, sub=None, label_at="front"):
        self.items.append((0, x + y, "plate", dict(x=x, y=y, z=z, w=w, d=d, h=h, color=color,
                                                  label=label, sub=sub, label_at=label_at)))

    def block(self, x, y, z, w, d, h, color, label=None, sub=None, top=None):
        self.items.append((2, x + y + w + d, "block", dict(x=x, y=y, z=z, w=w, d=d, h=h, color=color,
                                                           label=label, sub=sub, top=top)))

    def cylinder(self, cx, cy, z, r, h, color, label=None, sub=None):
        self.items.append((2, cx + cy + r, "cyl", dict(cx=cx, cy=cy, z=z, r=r, h=h, color=color,
                                                       label=label, sub=sub)))

    def cable(self, pts, z, color=None, width=2.0, glow=False, label=None, label_seg=0, dash=None, arrow=True, label_t=0.5):
        self.items.append((1, 0, "cable", dict(pts=pts, z=z, color=color, width=width, glow=glow,
                                               label=label, label_seg=label_seg, dash=dash, arrow=arrow, label_t=label_t)))

    def text(self, x, y, z, s, size=13, color="text", weight=600, anchor="middle", dy=0, mono=False, rotate=0):
        self.items.append((9, 0, "text", dict(x=x, y=y, z=z, s=s, size=size, color=color, weight=weight,
                                              anchor=anchor, dy=dy, mono=mono, rotate=rotate)))

    def cloud(self, x, y, z, color, label=None, sub=None, size=1.0):
        self.items.append((3, 0, "cloud", dict(x=x, y=y, z=z, color=color, label=label, sub=sub, size=size)))

    def riser(self, x, y, z0, z1, color=None, dash="4 4"):
        """vertical line from (x,y,z0) up to (x,y,z1)"""
        self.items.append((1, 0, "riser", dict(x=x, y=y, z0=z0, z1=z1, color=color, dash=dash)))

    # ---- projection -------------------------------------------------------
    def p(self, x, y, z=0):
        return ((x - y) * COS * self.u, (x + y) * SIN * self.u - z * self.u)


def _poly(pts, fill, stroke, sw=1.0, extra=""):
    s = " ".join(f"{a:.1f},{b:.1f}" for a, b in pts)
    return f'<polygon points="{s}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}" stroke-linejoin="round"{extra}/>'


def render(scene, mode, title):
    P = PALETTES[mode]
    C = P["colors"]
    out, bbox = [], [1e9, 1e9, -1e9, -1e9]

    def grow(pt, pad=0):
        bbox[0] = min(bbox[0], pt[0] - pad); bbox[1] = min(bbox[1], pt[1] - pad)
        bbox[2] = max(bbox[2], pt[0] + pad); bbox[3] = max(bbox[3], pt[1] + pad)

    def col(c):
        return C.get(c, P.get(c, c)) if c else P["cable"]

    def faces(accent):
        """top, left, right fills and edge colour for an accent colour"""
        base = mix(P["bg"], accent, P["face_mix"])
        t, l, r = P["shade"]
        if mode == "dark":
            return scale(base, 1.0 + 0.55 * (t - 1) + 0.0), scale(base, t * 0.78), scale(base, t * 0.58), accent
        return mix(P["bg"], accent, 0.16), mix(P["bg"], accent, 0.34), mix(P["bg"], accent, 0.52), accent

    def label_block(cx, cy, label, sub, size=14):
        s = []
        if label:
            s.append(f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" x="{cx:.1f}" y="{cy:.1f}" text-anchor="middle" font-family="{FONT}" '
                     f'font-size="{size}" font-weight="700" fill="{P["text"]}">{escape(label)}</text>')
            grow((cx - len(label) * size * 0.32, cy - size), 4); grow((cx + len(label) * size * 0.32, cy), 4)
        if sub:
            for i, line in enumerate(sub.split("\n")):
                yy = cy + 16 + i * 15
                s.append(f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" x="{cx:.1f}" y="{yy:.1f}" text-anchor="middle" font-family="{FONT}" '
                         f'font-size="12" font-weight="500" fill="{P["muted"]}">{escape(line)}</text>')
                grow((cx - len(line) * 3.6, yy), 4); grow((cx + len(line) * 3.6, yy), 4)
        return "".join(s)

    later = []
    for layer, depth, kind, a in sorted(scene.items, key=lambda i: (i[0], i[1])):
        if kind == "plate":
            x, y, z, w, d, h = a["x"], a["y"], a["z"], a["w"], a["d"], a["h"]
            pt = scene.p
            top = [pt(x, y, z + h), pt(x + w, y, z + h), pt(x + w, y + d, z + h), pt(x, y + d, z + h)]
            left = [pt(x, y + d, z), pt(x + w, y + d, z), pt(x + w, y + d, z + h), pt(x, y + d, z + h)]
            right = [pt(x + w, y, z), pt(x + w, y + d, z), pt(x + w, y + d, z + h), pt(x + w, y, z + h)]
            acc = col(a["color"]) if a["color"] else P["plate_edge"]
            topf = mix(P["plate"], acc, 0.06 if mode == "dark" else 0.05)
            out.append(_poly(left, scale(topf, 0.8 if mode == "dark" else 0.93), acc, 1.2))
            out.append(_poly(right, scale(topf, 0.65 if mode == "dark" else 0.87), acc, 1.2))
            out.append(_poly(top, topf, acc, 1.4, ' stroke-opacity="0.9"'))
            for q in top + left + right:
                grow(q, 2)
            if a["label"]:
                # label along the front-left edge, rotated to follow it
                lx, ly = pt(x + 0.6, y + d + 0.15, z) if a["label_at"] == "front" else pt(x + w + 0.15, y + 0.6, z)
                ang = 30 if a["label_at"] == "front" else -30
                colr = acc if a["color"] else P["muted"]
                later.append(f'<g transform="translate({lx:.1f},{ly + 18:.1f}) rotate({ang})">'
                             f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" font-family="{FONT}" font-size="14" font-weight="700" letter-spacing="0.4" '
                             f'fill="{colr}">{escape(a["label"])}</text>'
                             + (f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" y="17" font-family="{FONT}" font-size="12" fill="{P["muted"]}">{escape(a["sub"])}</text>' if a["sub"] else "")
                             + "</g>")
                grow((lx + 260 * math.cos(math.radians(ang)), ly + 40 + 260 * math.sin(math.radians(ang))), 6)
        elif kind in ("cable", "riser"):
            c = col(a["color"])
            if kind == "riser":
                p0, p1 = scene.p(a["x"], a["y"], a["z0"]), scene.p(a["x"], a["y"], a["z1"])
                out.append(f'<line x1="{p0[0]:.1f}" y1="{p0[1]:.1f}" x2="{p1[0]:.1f}" y2="{p1[1]:.1f}" '
                           f'stroke="{c}" stroke-width="2" stroke-dasharray="{a["dash"]}" stroke-linecap="round"/>')
                continue
            pts = [scene.p(px, py, a["z"]) for px, py in a["pts"]]
            d = "M" + " L".join(f"{px:.1f},{py:.1f}" for px, py in pts)
            dash = f' stroke-dasharray="{a["dash"]}"' if a["dash"] else ""
            if a["glow"]:
                out.append(f'<path d="{d}" fill="none" stroke="{c}" stroke-width="{a["width"] * 4}" '
                           f'stroke-opacity="0.22" stroke-linecap="round" stroke-linejoin="round" filter="url(#glow)"/>')
            out.append(f'<path d="{d}" fill="none" stroke="{c}" stroke-width="{a["width"]}" '
                       f'stroke-linecap="round" stroke-linejoin="round"{dash}/>')
            if a["arrow"]:
                (x0, y0), (x1, y1) = pts[-2], pts[-1]
                ang = math.atan2(y1 - y0, x1 - x0)
                L, W = 11 + a["width"], 5 + a["width"] * 0.8
                tip = (x1, y1)
                b1 = (x1 - L * math.cos(ang) + W * math.sin(ang), y1 - L * math.sin(ang) - W * math.cos(ang))
                b2 = (x1 - L * math.cos(ang) - W * math.sin(ang), y1 - L * math.sin(ang) + W * math.cos(ang))
                out.append(_poly([tip, b1, b2], c, c, 1))
            for q in pts:
                grow(q, 6)
            if a["label"]:
                (x0, y0), (x1, y1) = pts[a["label_seg"]], pts[a["label_seg"] + 1]
                t = a["label_t"]
                mx, my = x0 + (x1 - x0) * t, y0 + (y1 - y0) * t
                lines = a["label"].split("\n")
                wmax = max(len(l) for l in lines) * 6.6 + 18
                hh = 16 * len(lines) + 8
                later.append(f'<rect x="{mx - wmax / 2:.1f}" y="{my - hh / 2:.1f}" width="{wmax:.1f}" height="{hh}" rx="7" '
                             f'fill="{P["bg"]}" stroke="{c}" stroke-width="1.2"/>')
                for i, l in enumerate(lines):
                    later.append(f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" x="{mx:.1f}" y="{my - hh / 2 + 17 + i * 16:.1f}" text-anchor="middle" '
                                 f'font-family="{FONT}" font-size="12" font-weight="600" fill="{c}">{escape(l)}</text>')
                grow((mx - wmax / 2, my - hh / 2), 4); grow((mx + wmax / 2, my + hh / 2), 4)
        elif kind == "block":
            x, y, z, w, d, h = a["x"], a["y"], a["z"], a["w"], a["d"], a["h"]
            pt = scene.p
            accent = col(a["color"])
            tf, lf, rf, ed = faces(accent)
            top = [pt(x, y, z + h), pt(x + w, y, z + h), pt(x + w, y + d, z + h), pt(x, y + d, z + h)]
            left = [pt(x, y + d, z), pt(x + w, y + d, z), pt(x + w, y + d, z + h), pt(x, y + d, z + h)]
            right = [pt(x + w, y, z), pt(x + w, y + d, z), pt(x + w, y + d, z + h), pt(x + w, y, z + h)]
            # soft contact shadow
            sh = [pt(x + 0.15, y + 0.25, z), pt(x + w + 0.35, y + 0.25, z), pt(x + w + 0.35, y + d + 0.35, z), pt(x + 0.15, y + d + 0.35, z)]
            out.append(_poly(sh, "#000000", "none", 0, f' fill-opacity="{0.35 if mode == "dark" else 0.08}" filter="url(#soft)"'))
            out.append(_poly(left, lf, ed, 1.1, ' stroke-opacity="0.75"'))
            out.append(_poly(right, rf, ed, 1.1, ' stroke-opacity="0.75"'))
            out.append(_poly(top, tf, ed, 1.4))
            if a["top"]:   # little status light / port strip on the front face
                fx, fy = pt(x + w * 0.18, y + d, z + h * 0.5)
                for i in range(3):
                    px, py = fx + i * 7 * COS, fy + i * 7 * SIN
                    out.append(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="1.8" fill="{accent}"/>')
            for q in top + left + right:
                grow(q, 2)
            cx, cy = pt(x + w / 2, y + d / 2, z + h)
            if a["label"] or a["sub"]:
                later.append(label_block(cx, cy - 26 - (15 * (len(a["sub"].split("\n")) ) if a["sub"] else 0), a["label"], a["sub"]))
        elif kind == "cyl":
            cx0, cy0, z, r, h = a["cx"], a["cy"], a["z"], a["r"], a["h"]
            accent = col(a["color"])
            tf, lf, rf, ed = faces(accent)
            bx, by = scene.p(cx0, cy0, z)
            tx, ty = scene.p(cx0, cy0, z + h)
            rx, ry = r * scene.u * 1.2247, r * scene.u * 0.7071
            gid = f"cg{mode}{len(out)}"
            out.append(f'<defs><linearGradient id="{gid}" x1="0" x2="1"><stop offset="0" stop-color="{lf}"/>'
                       f'<stop offset="1" stop-color="{rf}"/></linearGradient></defs>')
            out.append(f'<ellipse cx="{bx + 0.3 * rx:.1f}" cy="{by + 0.25 * ry:.1f}" rx="{rx * 1.05:.1f}" ry="{ry * 1.05:.1f}" '
                       f'fill="#000" fill-opacity="{0.35 if mode == "dark" else 0.08}" filter="url(#soft)"/>')
            body = (f'M{bx - rx:.1f},{by:.1f} A{rx:.1f},{ry:.1f} 0 0 0 {bx + rx:.1f},{by:.1f} '
                    f'L{tx + rx:.1f},{ty:.1f} A{rx:.1f},{ry:.1f} 0 0 1 {tx - rx:.1f},{ty:.1f} Z')
            out.append(f'<path d="{body}" fill="url(#{gid})" stroke="{ed}" stroke-width="1.1" stroke-opacity="0.75"/>')
            # disk bands, like a database stack
            for k in (1, 2):
                zz = z + h * k / 3
                _, yy = scene.p(cx0, cy0, zz)
                out.append(f'<path d="M{bx - rx:.1f},{yy:.1f} A{rx:.1f},{ry:.1f} 0 0 0 {bx + rx:.1f},{yy:.1f}" '
                           f'fill="none" stroke="{ed}" stroke-width="1" stroke-opacity="0.45"/>')
            out.append(f'<ellipse cx="{tx:.1f}" cy="{ty:.1f}" rx="{rx:.1f}" ry="{ry:.1f}" fill="{tf}" stroke="{ed}" stroke-width="1.4"/>')
            grow((bx - rx, by + ry), 2); grow((tx + rx, ty - ry), 2)
            if a["label"] or a["sub"]:
                later.append(label_block(tx, ty - ry - 12 - (15 * len(a["sub"].split("\n")) if a["sub"] else 0), a["label"], a["sub"]))
        elif kind == "cloud":
            cx, cy = scene.p(a["x"], a["y"], a["z"])
            s = a["size"]
            accent = col(a["color"])
            tf, lf, rf, ed = faces(accent)
            path = ("M -46 18 C -70 18 -72 -12 -48 -14 C -46 -40 -10 -46 2 -26 C 14 -44 48 -38 46 -12 "
                    "C 70 -12 70 18 46 18 Z")
            out.append(f'<g transform="translate({cx:.1f},{cy:.1f}) scale({s})">'
                       f'<path d="{path}" transform="translate(4,8)" fill="{rf}" stroke="{ed}" stroke-width="1.2" stroke-opacity="0.6"/>'
                       f'<path d="{path}" fill="{tf}" stroke="{ed}" stroke-width="1.6"/></g>')
            grow((cx - 75 * s, cy - 50 * s), 2); grow((cx + 75 * s, cy + 28 * s), 2)
            if a["label"] or a["sub"]:
                later.append(label_block(cx, cy - 56 * s - (15 * len(a["sub"].split("\n")) if a["sub"] else 0), a["label"], a["sub"]))
        elif kind == "text":
            x, y = scene.p(a["x"], a["y"], a["z"])
            fam = MONO if a["mono"] else FONT
            fill = col(a["color"]) if a["color"] not in ("text", "muted") else P[a["color"]]
            rot = f' transform="rotate({a["rotate"]} {x:.1f} {y + a["dy"]:.1f})"' if a["rotate"] else ""
            later.append(f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" x="{x:.1f}" y="{y + a["dy"]:.1f}" text-anchor="{a["anchor"]}" font-family="{fam}" '
                         f'font-size="{a["size"]}" font-weight="{a["weight"]}" letter-spacing="0.3" fill="{fill}"{rot}>{escape(a["s"])}</text>')
            grow((x - len(a["s"]) * a["size"] * 0.3 * (1 if a["anchor"] == "middle" else 0), y - a["size"]), 4)
            grow((x + len(a["s"]) * a["size"] * (0.3 if a["anchor"] == "middle" else 0.6), y + 4), 4)

    pad = 28
    x0, y0, x1, y1 = bbox[0] - pad, bbox[1] - pad, bbox[2] + pad, bbox[3] + pad
    if scene.legend:
        lx, ly = x1 - 200, y0 + 24
        for i, (c, t) in enumerate(scene.legend):
            tf, lf, rf, ed = faces(col(c))
            cx, cy, k = lx, ly + i * 28, 9
            later.append(_poly([(cx, cy - k), (cx + k * 1.7, cy), (cx, cy + k), (cx - k * 1.7, cy)], tf, ed, 1.2))
            later.append(_poly([(cx - k * 1.7, cy), (cx, cy + k), (cx, cy + k + 7), (cx - k * 1.7, cy + 7)], lf, ed, 1))
            later.append(_poly([(cx + k * 1.7, cy), (cx, cy + k), (cx, cy + k + 7), (cx + k * 1.7, cy + 7)], rf, ed, 1))
            later.append(f'<text stroke="{P['bg']}" stroke-width="4" stroke-linejoin="round" paint-order="stroke" x="{cx + 26:.1f}" y="{cy + 7:.1f}" font-family="{FONT}" font-size="13" '
                         f'font-weight="600" fill="{P["muted"]}">{escape(t)}</text>')
    W, H = x1 - x0, y1 - y0
    defs = ('<defs><filter id="glow" x="-50%" y="-50%" width="200%" height="200%"><feGaussianBlur stdDeviation="4"/></filter>'
            '<filter id="soft" x="-20%" y="-20%" width="140%" height="140%"><feGaussianBlur stdDeviation="3"/></filter></defs>')
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{x0:.0f} {y0:.0f} {W:.0f} {H:.0f}" '
            f'width="{W:.0f}" height="{H:.0f}" role="img" aria-label="{escape(title)}">'
            f'<title>{escape(title)}</title>{defs}'
            f'<rect x="{x0:.0f}" y="{y0:.0f}" width="{W:.0f}" height="{H:.0f}" rx="12" fill="{P["bg"]}"/>'
            + "".join(out) + "".join(later) + "</svg>")

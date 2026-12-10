"""Tiny isometric SVG renderer: platforms, blocks, animated flows and labels on an x/y/z grid (no dependencies).

x runs to the lower right, y to the lower left, z up. Blocks and flow segments are drawn in painter's order
from a topological sort, so a block hides the flows behind it and not the ones in front.
"""
import math
from html import escape

C, S = math.cos(math.radians(30)), 0.5
FONT = "'Space Grotesk','Inter',system-ui,sans-serif"
MONO = "'JetBrains Mono','DejaVu Sans Mono',monospace"


def hsl(h, s, l, a=None):
    return f"hsla({h},{s}%,{l}%,{a})" if a is not None else f"hsl({h},{s}%,{l}%)"


class Iso:
    def __init__(self, pid, unit=24):
        self.pid, self.U = pid, unit
        self.layers = {"ground": [], "platform": [], "flows": [], "blocks": [], "labels": []}
        self.pts = []

    def p(self, x, y, z=0.0):
        sx, sy = (x - y) * C * self.U, (x + y) * S * self.U - z * self.U
        self.pts.append((sx, sy))
        return sx, sy

    def poly(self, pts, **attrs):
        d = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
        a = " ".join(f'{k.replace("_", "-")}="{v}"' for k, v in attrs.items())
        return f'<polygon points="{d}" {a}/>'

    # ---- solids -------------------------------------------------------------------------------
    def _faces(self, x, y, z, w, d, h):
        P = self.p
        top = [P(x, y, z + h), P(x + w, y, z + h), P(x + w, y + d, z + h), P(x, y + d, z + h)]
        right = [P(x + w, y, z), P(x + w, y + d, z), P(x + w, y + d, z + h), P(x + w, y, z + h)]
        left = [P(x, y + d, z), P(x + w, y + d, z), P(x + w, y + d, z + h), P(x, y + d, z + h)]
        return top, left, right

    def platform(self, x, y, z, w, d, h, label, hue=200, grid=True, sub=None):
        top, left, right = self._faces(x, y, z, w, d, h)
        out = [f'<g class="plat">']
        sh = [self.p(x + .6, y + .6, 0), self.p(x + w + .6, y + .6, 0), self.p(x + w + .6, y + d + .6, 0), self.p(x + .6, y + d + .6, 0)]
        out.append(self.poly(sh, fill="#000", opacity=".45", filter=f"url(#{self.pid}-blur)"))
        out.append(self.poly(left, fill=hsl(hue, 30, 13)))
        out.append(self.poly(right, fill=hsl(hue, 30, 9)))
        out.append(self.poly(top, fill=hsl(hue, 32, 15)))
        if grid:
            for gx in range(int(x) + 1, int(x + w)):
                a, b = self.p(gx, y, z + h), self.p(gx, y + d, z + h)
                out.append(f'<line x1="{a[0]:.1f}" y1="{a[1]:.1f}" x2="{b[0]:.1f}" y2="{b[1]:.1f}" stroke="{hsl(hue, 40, 21)}" stroke-width=".6"/>')
            for gy in range(int(y) + 1, int(y + d)):
                a, b = self.p(x, gy, z + h), self.p(x + w, gy, z + h)
                out.append(f'<line x1="{a[0]:.1f}" y1="{a[1]:.1f}" x2="{b[0]:.1f}" y2="{b[1]:.1f}" stroke="{hsl(hue, 40, 21)}" stroke-width=".6"/>')
        out.append(self.poly(top, fill="none", stroke=hsl(hue, 90, 62), stroke_width="1.4", stroke_opacity=".9"))
        out.append(self.poly(left, fill="none", stroke=hsl(hue, 90, 62), stroke_width=".8", stroke_opacity=".5"))
        out.append(self.poly(right, fill="none", stroke=hsl(hue, 90, 62), stroke_width=".8", stroke_opacity=".5"))
        # label on the front-left vertical face
        ox, oy = self.p(x + .5, y + d, z + h)
        fs = min(13, self.U * h * .55)
        out.append(f'<text transform="matrix({C:.4f},{S},0,1,{ox:.1f},{oy:.1f})" y="{self.U * h * .5 + fs * .36:.1f}" '
                   f'font-family="{MONO}" font-size="{fs:.1f}" font-weight="700" letter-spacing="1.5" fill="{hsl(hue, 90, 72)}">{escape(label)}</text>')
        if sub:
            ox, oy = self.p(x + w, y + .5, z + h)
            out.append(f'<text transform="matrix({C:.4f},{-S},0,1,{ox:.1f},{oy:.1f})" y="{self.U * h * .5 + fs * .36:.1f}" '
                       f'font-family="{MONO}" font-size="{fs * .85:.1f}" letter-spacing="1" fill="{hsl(hue, 60, 60)}">{escape(sub)}</text>')
        out.append("</g>")
        self.layers["platform"].append("\n".join(out))

    def block(self, x, y, z, w, d, h, title, lines=(), hue=190, external=False, tag=None):
        top, left, right = self._faces(x, y, z, w, d, h)
        out = [f'<g class="{"ext" if external else "blk"}">']
        sh = [self.p(x + .35, y + .35, z), self.p(x + w + .35, y + .35, z), self.p(x + w + .35, y + d + .35, z), self.p(x + .35, y + d + .35, z)]
        out.append(self.poly(sh, fill="#000", opacity=".5", filter=f"url(#{self.pid}-blur)"))
        if external:
            ft, fl, fr, edge, ink, sub = hsl(hue, 18, 24), hsl(hue, 18, 17), hsl(hue, 18, 12), hsl(hue, 70, 66), hsl(hue, 40, 92), hsl(hue, 30, 74)
            dash = 'stroke-dasharray="5 4"'
        else:
            ft, fl, fr, edge, ink, sub = hsl(hue, 70, 60), hsl(hue, 55, 38), hsl(hue, 55, 27), hsl(hue, 95, 80), hsl(228, 45, 9), hsl(228, 35, 17)
            dash = ""
        out.append(self.poly(left, fill=fl))
        out.append(self.poly(right, fill=fr))
        out.append(self.poly(top, fill=ft))
        if not external:  # sheen on the top face
            out.append(self.poly(top, fill=f"url(#{self.pid}-sheen)"))
        for f, wdt in ((top, 1.3), (left, .9), (right, .9)):
            pts = " ".join(f"{a:.1f},{b:.1f}" for a, b in f)
            out.append(f'<polygon points="{pts}" fill="none" stroke="{edge}" stroke-width="{wdt}" stroke-linejoin="round" {dash}/>')
        # text on the top face, iso-projected
        ox, oy = self.p(x, y, z + h)
        avail = w * self.U - 22
        tfs = min(15.5, avail / max(1, len(title)) / .56)
        out.append(f'<g transform="matrix({C:.4f},{S},{-C:.4f},{S},{ox:.1f},{oy:.1f})">')
        ty = 14 + tfs
        out.append(f'<text x="11" y="{ty:.1f}" font-family="{FONT}" font-size="{tfs:.1f}" font-weight="700" fill="{ink}">{escape(title)}</text>')
        ty += 6
        for ln in lines:
            fs = min(11, avail / max(1, len(ln)) / .6)
            ty += fs + 4.5
            out.append(f'<text x="11" y="{ty:.1f}" font-family="{MONO}" font-size="{fs:.1f}" fill="{sub}">{escape(ln)}</text>')
        out.append("</g>")
        if tag:  # small tag on the front-left vertical face
            ox, oy = self.p(x + .35, y + d, z + h)
            fs = min(10.5, self.U * h * .42)
            out.append(f'<text transform="matrix({C:.4f},{S},0,1,{ox:.1f},{oy:.1f})" y="{self.U * h * .5 + fs * .36:.1f}" '
                       f'font-family="{MONO}" font-size="{fs:.1f}" font-weight="600" letter-spacing="1" fill="{hsl(hue, 90, 86) if not external else ink}">{escape(tag)}</text>')
        out.append("</g>")
        self.items.append(((x, y, z, x + w, y + d, z + h), "\n".join(out)))

    # ---- flows --------------------------------------------------------------------------------
    def flow(self, path, z, label=None, hue=185, speed=1.1, lpos=None):
        col = hsl(hue, 95, 66)
        self.markers.add(hue)
        e = .05
        for (ax, ay), (bx, by) in zip(path, path[1:]):
            pa, pm, pb = self.p(ax, ay, z), self.p((ax + bx) / 2, (ay + by) / 2, z), self.p(bx, by, z)
            d = f"M {pa[0]:.1f} {pa[1]:.1f} L {pm[0]:.1f} {pm[1]:.1f} L {pb[0]:.1f} {pb[1]:.1f}"
            svg = (f'<path d="{d}" fill="none" stroke="{col}" stroke-opacity=".2" stroke-width="7" stroke-linecap="round"/>'
                   f'<path d="{d}" fill="none" stroke="{col}" stroke-width="2" class="flow" style="animation-duration:{speed}s" '
                   f'marker-mid="url(#{self.pid}-ah{hue})"/>')
            ex, ey = (0, e) if ay == by else (e, 0)
            self.items.append(((min(ax, bx) - ex, min(ay, by) - ey, z, max(ax, bx) + ex, max(ay, by) + ey, z + e), svg))
        if label:
            if lpos is None:
                segs = list(zip(path, path[1:]))
                (ax, ay), (bx, by) = max(segs, key=lambda s: abs(s[1][0] - s[0][0]) + abs(s[1][1] - s[0][1]))
                lpos = ((ax + bx) / 2, (ay + by) / 2)
            self.label(lpos[0], lpos[1], z, label, hue)

    def label(self, x, y, z, text, hue=185, dy=-12):
        sx, sy = self.p(x, y, z)
        lines = text.split("\n")
        fs = 10.5
        wpx = max(len(l) for l in lines) * fs * .6 + 14
        hpx = len(lines) * (fs + 3) + 7
        rx, ry = sx - wpx / 2, sy + dy - hpx / 2
        self.pts += [(rx, ry), (rx + wpx, ry + hpx)]
        t = "".join(f'<tspan x="{sx:.1f}" dy="{0 if i == 0 else fs + 3}">{escape(l)}</tspan>' for i, l in enumerate(lines))
        self.layers["labels"].append(
            f'<rect x="{rx:.1f}" y="{ry:.1f}" width="{wpx:.1f}" height="{hpx:.1f}" rx="6" fill="{hsl(228, 40, 8, .92)}" stroke="{hsl(hue, 90, 66)}" stroke-width=".8"/>'
            f'<text x="{sx:.1f}" y="{ry + fs + 3.5:.1f}" text-anchor="middle" font-family="{MONO}" font-size="{fs}" fill="{hsl(hue, 90, 82)}">{t}</text>')

    def note(self, x, y, z, text, hue=220, anchor="start", size=11.5):
        sx, sy = self.p(x, y, z)
        lines = text.split("\n")
        self.pts += [(sx - (0 if anchor == "start" else len(max(lines, key=len)) * size * .6), sy - size),
                     (sx + len(max(lines, key=len)) * size * .6, sy + len(lines) * (size + 4))]
        t = "".join(f'<tspan x="{sx:.1f}" dy="{0 if i == 0 else size + 4}">{escape(l)}</tspan>' for i, l in enumerate(lines))
        self.layers["labels"].append(f'<text x="{sx:.1f}" y="{sy:.1f}" text-anchor="{anchor}" font-family="{MONO}" font-size="{size}" fill="{hsl(hue, 50, 72)}">{t}</text>')

    def _sbox(self, b):
        x0, y0, z0, x1, y1, z1 = b
        pts = [((x - y) * C * self.U, (x + y) * S * self.U - z * self.U) for x in (x0, x1) for y in (y0, y1) for z in (z0, z1)]
        xs, ys = [p[0] for p in pts], [p[1] for p in pts]
        return min(xs), min(ys), max(xs), max(ys)

    def _sorted(self):
        """Painter's order by a topological sort: A after B when A lies beyond B on some axis and they overlap on screen."""
        n, items = len(self.items), self.items
        sb = [self._sbox(b) for b, _ in items]
        after = [set() for _ in range(n)]  # after[i] = items that must be drawn before i
        for i in range(n):
            for j in range(n):
                if i == j:
                    continue
                a, b = sb[i], sb[j]
                if a[0] >= b[2] - .5 or b[0] >= a[2] - .5 or a[1] >= b[3] - .5 or b[1] >= a[3] - .5:
                    continue
                A, B = items[i][0], items[j][0]
                if A[0] >= B[3] - 1e-6 or A[1] >= B[4] - 1e-6 or A[2] >= B[5] - 1e-6:
                    after[i].add(j)
        out, done, todo = [], set(), list(range(n))
        while todo:
            ready = [i for i in todo if after[i] <= done] or [todo[0]]
            for i in ready:
                out.append(items[i][1]); done.add(i); todo.remove(i)
        return out

    # ---- output -------------------------------------------------------------------------------
    markers: set

    def render(self, title, subtitle, legend, foot=None):
        xs, ys = [p[0] for p in self.pts], [p[1] for p in self.pts]
        pad, head = 40, 104
        foot = foot.split('\n') if foot else []
        minx, maxx, miny, maxy = min(xs) - pad, max(xs) + pad, min(ys) - pad - head, max(ys) + pad + 10 + 18 * len(foot)
        W, H = maxx - minx, maxy - miny
        defs = [f'<filter id="{self.pid}-blur" x="-20%" y="-20%" width="140%" height="140%"><feGaussianBlur stdDeviation="5"/></filter>',
                f'<linearGradient id="{self.pid}-sheen" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#fff" stop-opacity=".28"/>'
                f'<stop offset=".55" stop-color="#fff" stop-opacity="0"/></linearGradient>',
                f'<radialGradient id="{self.pid}-bg" cx="50%" cy="45%" r="75%"><stop offset="0" stop-color="{hsl(226, 45, 13)}"/>'
                f'<stop offset="1" stop-color="{hsl(230, 50, 5)}"/></radialGradient>']
        for h in sorted(self.markers):
            defs.append(f'<marker id="{self.pid}-ah{h}" viewBox="0 0 10 10" refX="5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
                        f'<path d="M0,0 L10,5 L0,10 z" fill="{hsl(h, 95, 70)}"/></marker>')
        # legend as a row of chips, right aligned
        chips, cx = [], minx + 28
        for hue, name in legend:
            wch = len(name) * 6.6 + 30
            chips.append(f'<rect x="{cx:.1f}" y="{miny + 72:.1f}" width="{wch:.1f}" height="20" rx="10" fill="{hsl(hue, 40, 14)}" stroke="{hsl(hue, 80, 60)}" stroke-width=".8"/>'
                         f'<circle cx="{cx + 11:.1f}" cy="{miny + 82:.1f}" r="4.5" fill="{hsl(hue, 70, 60) if hue >= 0 else "none"}"/>'
                         f'<text x="{cx + 21:.1f}" y="{miny + 86:.1f}" font-family="{MONO}" font-size="11" fill="{hsl(hue, 60, 84)}">{escape(name)}</text>')
            cx += wch + 8
        blocks = self._sorted()
        css = (".flow{stroke-dasharray:7 7;animation:flow linear infinite}@keyframes flow{to{stroke-dashoffset:-14}}"
               "@media (prefers-reduced-motion:reduce){.flow{animation:none}}")
        return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{minx:.0f} {miny:.0f} {W:.0f} {H:.0f}" width="{W:.0f}" height="{H:.0f}" role="img" aria-label="{escape(title)}">'
                f'<style>{css}</style><defs>{"".join(defs)}</defs>'
                f'<rect x="{minx:.0f}" y="{miny:.0f}" width="{W:.0f}" height="{H:.0f}" fill="url(#{self.pid}-bg)"/>'
                f'<text x="{minx + 28:.1f}" y="{miny + 42:.1f}" font-family="{FONT}" font-size="26" font-weight="700" fill="#eef3ff">{escape(title)}</text>'
                f'<text x="{minx + 28:.1f}" y="{miny + 62:.1f}" font-family="{MONO}" font-size="12" fill="{hsl(215, 30, 66)}">{escape(subtitle)}</text>'
                + "".join(chips)
                + "".join(self.layers["platform"]) + "".join(self.layers["flows"]) + "".join(blocks) + "".join(self.layers["labels"])
                + "".join(f'<text x="{minx + 28:.1f}" y="{maxy - 22 - 18 * (len(foot) - 1 - k):.1f}" font-family="{MONO}" font-size="12.5" fill="{hsl(215, 35, 72)}">{escape(t)}</text>' for k, t in enumerate(foot))
                + "</svg>")


def new(pid, unit=24):
    i = Iso(pid, unit)
    i.markers = set()
    i.items = []
    return i

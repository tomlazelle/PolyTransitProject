#!/usr/bin/env python3
"""Export a .drawio diagram to SVG without the draw.io desktop app (no Node or browser needed).

This is a deliberately small exporter for the diagrams on this site: rounded rectangles, cylinders, text, and orthogonal edges
(straight, or with waypoints). It reads the same file you edit in draw.io, so the SVG is regenerated, never hand-edited:

    python3 website/scripts/drawio-to-svg.py website/public/diagrams/what-is-polytransit.drawio

The SVG gets its own white card background, so it reads the same in the light and the dark theme of the site.
"""
import html
import re
import sys
import xml.etree.ElementTree as ET


def style_of(cell):
    d = {}
    for part in (cell.get("style") or "").split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            d[k] = v
        elif part:
            d[part] = "1"
    return d


def wrap(text, width, size):
    """Greedy word wrap using an average glyph width of 0.55 em."""
    per = max(1, int(width / (size * 0.58)))
    lines, cur = [], ""
    for w in text.split(" "):
        if cur and len(cur) + 1 + len(w) > per:
            lines.append(cur)
            cur = w
        else:
            cur = (cur + " " + w).strip()
    if cur:
        lines.append(cur)
    return lines


def label_lines(value, size, width):
    """(text, font size, bold) for each line; <small> lines are smaller, <br> splits lines."""
    out = []
    for raw in re.split(r"<br\s*/?>", html.unescape(value or "")):
        small = "<small>" in raw
        txt = html.unescape(re.sub(r"<[^>]+>", "", raw)).strip()
        if not txt:
            continue
        fs = size - 2 if small else size
        for line in wrap(txt, width - 16, fs):
            out.append((line, fs, not small and size >= 16))
    return out


def anchor(g, fx, fy):
    x, y, w, h = g
    return (x + w * fx, y + h * fy)


def main(path):
    root = ET.parse(path).getroot()
    model = root.find(".//mxGraphModel") if root.tag != "mxGraphModel" else root
    cells = {c.get("id"): c for c in model.iter("mxCell")}
    geom = {}
    for i, c in cells.items():
        g = c.find("mxGeometry")
        if c.get("vertex") and g is not None:
            geom[i] = tuple(float(g.get(k, 0)) for k in ("x", "y", "width", "height"))
    xs = [g[0] for g in geom.values()] + [g[0] + g[2] for g in geom.values()]
    ys = [g[1] for g in geom.values()] + [g[1] + g[3] for g in geom.values()]
    for c in cells.values():  # edge waypoints, and the label that may sit on them, can lie outside every shape
        half = len(c.get("value") or "") * 12 * 0.55 / 2 + 4 if c.get("edge") else 0
        for p in c.iter("mxPoint"):
            xs += [float(p.get("x", 0)) - half, float(p.get("x", 0)) + half]
            ys.append(float(p.get("y", 0)))
    # the diagram title and legend are text cells with a geometry, so they are already in geom
    pad = 24
    minx, miny, maxx, maxy = min(xs) - pad, min(ys) - pad, max(xs) + pad, max(ys) + pad
    W, H = maxx - minx, maxy - miny
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{minx:g} {miny:g} {W:g} {H:g}" width="{W:g}" height="{H:g}" '
           f'font-family="-apple-system, Segoe UI, Helvetica, Arial, sans-serif" role="img">',
           '<defs>'
           '<marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
           '<path d="M0 0L10 5L0 10z" fill="#8A94A6"/></marker>'
           '<marker id="g" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
           '<path d="M0 0L10 5L0 10z" fill="#1E7F3E"/></marker>'
           '<marker id="r" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
           '<path d="M0 0L10 5L0 10z" fill="#C9302C"/></marker></defs>',
           f'<rect x="{minx:g}" y="{miny:g}" width="{W:g}" height="{H:g}" rx="10" fill="#FFFFFF" stroke="#D5DAE1"/>']

    def text_block(cx, cy, lines, color, anchor_="middle", x0=None):
        lh = [fs * 1.25 for _, fs, _ in lines]
        y = cy - sum(lh) / 2
        for (t, fs, bold), h in zip(lines, lh):
            y += h
            ax = x0 if x0 is not None else cx
            weight = ' font-weight="bold"' if bold else ""
            out.append(f'<text x="{ax:g}" y="{y - h * 0.22:g}" font-size="{fs}" text-anchor="{anchor_}" fill="{color}"'
                       f'{weight}>{html.escape(t)}</text>')

    for i, c in cells.items():
        if i not in geom:
            continue
        x, y, w, h = geom[i]
        s = style_of(c)
        size = int(s.get("fontSize", 12))
        color = s.get("fontColor", "#1B1F24")
        if "text" in s and "fillColor" not in s:
            lines = label_lines(c.get("value"), size, w)
            bold = int(s.get("fontStyle", 0)) & 1
            lines = [(t, fs, bool(bold)) for t, fs, _ in lines]
            text_block(x, y + h / 2, lines, color, "start", x)
            continue
        fill, stroke = s.get("fillColor", "#FFFFFF"), s.get("strokeColor", "#8A94A6")
        if s.get("shape") == "cylinder3":
            e = 10
            out.append(f'<path d="M{x:g} {y + e:g}A{w / 2:g} {e:g} 0 0 1 {x + w:g} {y + e:g}V{y + h - e:g}'
                       f'A{w / 2:g} {e:g} 0 0 1 {x:g} {y + h - e:g}Z" fill="{fill}" stroke="{stroke}" stroke-width="1.5"/>')
            out.append(f'<path d="M{x:g} {y + e:g}A{w / 2:g} {e:g} 0 0 0 {x + w:g} {y + e:g}" fill="none" stroke="{stroke}" stroke-width="1.5"/>')
            cy = y + h / 2 + e / 2
        else:
            arc = float(s.get("arcSize", 0)) / 100 * min(w, h) if "arcSize" in s else (min(w, h) * 0.1 if s.get("rounded") else 0)
            out.append(f'<rect x="{x:g}" y="{y:g}" width="{w:g}" height="{h:g}" rx="{arc:g}" fill="{fill}" stroke="{stroke}" stroke-width="1.5"/>')
            cy = y + h / 2
        text_block(x + w / 2, cy, label_lines(c.get("value"), size, w), color)

    labels = []
    for i, c in cells.items():
        if not c.get("edge"):
            continue
        s = style_of(c)
        if c.get("source") not in geom or c.get("target") not in geom:
            sys.exit(f"edge {i}: both ends must be shapes with a geometry (edges to edges or groups are not supported)")
        gs, gt = geom[c.get("source")], geom[c.get("target")]
        g = c.find("mxGeometry")
        wps = [(float(p.get("x")), float(p.get("y"))) for p in g.iter("mxPoint")]
        if "exitX" in s:
            fx, fy = float(s["exitX"]), float(s["exitY"])
            start = anchor(gs, fx, fy)
            horiz = fx in (0.0, 1.0)
            ex, ey = float(s["entryX"]), float(s["entryY"])
            end = anchor(gt, ex, ey)
            end_horiz = ex in (0.0, 1.0)
        else:
            # facing sides, centre to centre
            sx, sy = gs[0] + gs[2] / 2, gs[1] + gs[3] / 2
            tx, ty = gt[0] + gt[2] / 2, gt[1] + gt[3] / 2
            if abs(ty - sy) < abs(tx - sx):
                start = (gs[0] + gs[2] if tx > sx else gs[0], sy)
                end = (gt[0] if tx > sx else gt[0] + gt[2], ty)
                horiz = end_horiz = True
            else:
                start = (sx, gs[1] + gs[3] if ty > sy else gs[1])
                end = (tx, gt[1] if ty > sy else gt[1] + gt[3])
                horiz = end_horiz = False
        pts = [start]
        direction = horiz
        for nxt in wps + [end]:
            a = pts[-1]
            if a[0] != nxt[0] and a[1] != nxt[1]:
                pts.append((nxt[0], a[1]) if direction else (a[0], nxt[1]))
            pts.append(nxt)
            direction = not direction if (a[0] != nxt[0] and a[1] != nxt[1]) else direction
        last = pts[-1], pts[-2]
        if end_horiz != (last[0][1] == last[1][1]):
            sys.exit(f"edge {i}: the last segment does not reach its entry side perpendicularly; add a waypoint")
        d = "M" + "L".join(f"{px:g} {py:g}" for px, py in pts)
        fc = s.get("fontColor", "#5A626E")
        mark = "g" if fc == "#1E7F3E" else "r" if fc == "#C9302C" else "a"
        dash = ' stroke-dasharray="6 4"' if s.get("dashed") else ""
        out.append(f'<path d="{d}" fill="none" stroke="#8A94A6" stroke-width="1.5" stroke-linejoin="round"{dash} marker-end="url(#{mark})"/>')
        if c.get("value"):
            segs = list(zip(pts, pts[1:]))
            a, b = max(segs, key=lambda sg: abs(sg[0][0] - sg[1][0]) + abs(sg[0][1] - sg[1][1]))
            labels.append(((a[0] + b[0]) / 2, (a[1] + b[1]) / 2, c.get("value"), fc, a[1] == b[1]))
    for lx, ly, v, fc, horizontal in labels:
        tw = len(v) * 12 * 0.55 + 8
        ty = ly - 8 if horizontal else ly
        out.append(f'<rect x="{lx - tw / 2:g}" y="{ty - 9:g}" width="{tw:g}" height="16" fill="#FFFFFF"/>')
        out.append(f'<text x="{lx:g}" y="{ty + 3:g}" font-size="12" text-anchor="middle" fill="{fc}">{html.escape(v)}</text>')
    out.append("</svg>")
    dest = path[: -len(".drawio")] + ".svg"
    with open(dest, "w", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")
    print("wrote", dest)


if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].endswith(".drawio"):
        sys.exit("usage: drawio-to-svg.py <diagram>.drawio   (writes <diagram>.svg next to it)")
    main(sys.argv[1])

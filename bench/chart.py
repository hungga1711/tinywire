# Draws docs/chart.svg from the Node.js runs in bench/results/js-fan-*.jsonl.
import json, os

here = os.path.dirname(os.path.abspath(__file__))
SERIES = [("plain", "ws", "s0"), ("deflate", "ws + permessage-deflate", "s2"), ("tinywire", "ws + tinywire", "s1")]

def runs(conns):
    return [json.loads(l) for l in open(os.path.join(here, "results", f"js-fan-{conns}.jsonl")) if '"rate"' in l]

memory = {mode: [] for mode, _, _ in SERIES}
for conns in (1000, 2500, 5000):
    for mode in memory:
        rss = [r["rss_mb"] for r in runs(conns) if r["mode"] == mode and r["rate"] == 500]
        memory[mode].append((conns, sum(rss) / len(rss)))
rate = {mode: max(r["rate"] for r in runs(1000) if r["mode"] == mode and r["pass"]) for mode in memory}
size = {mode: next(r["wire_bytes_per_msg"] for r in runs(1000) if r["mode"] == mode and r["rate"] == 250) for mode in memory}

W, H = 840, 500
out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
       'aria-label="tinywire against ws with and without permessage-deflate: server memory as connections grow, messages per second, and bytes per message">',
       '''<style>
text{font-family:system-ui,-apple-system,"Segoe UI",Helvetica,Arial,sans-serif;font-size:12px;fill:#666}
.card{fill:#fff;stroke:rgba(11,11,11,.1)}.title{font-size:14px;font-weight:600;fill:#191919}.ink{fill:#191919}.strong{font-weight:600}
.grid{stroke:#e7e7e7}.axis{stroke:#c2c2c2}.gap{stroke:#c2c2c2}
.s0{stroke:#8a8a8a;fill:#8a8a8a}.s1{stroke:#257de0;fill:#257de0}.s2{stroke:#f47230;fill:#f47230}
.line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.dot{stroke:#fff;stroke-width:2}.bar{stroke:none}
@media (prefers-color-scheme:dark){text{fill:#9c9c9c}.card{fill:#191919;stroke:rgba(255,255,255,.1)}.title,.ink{fill:#efefef}
.grid{stroke:#303030}.axis,.gap{stroke:#474747}
.s0{stroke:#7d7d7d;fill:#7d7d7d}.s1{stroke:#338ced;fill:#338ced}.s2{stroke:#e76624;fill:#e76624}
.line{fill:none}.dot{stroke:#191919}.bar{stroke:none}}
</style>''',
       f'<rect class="card" x=".5" y=".5" width="{W-1}" height="{H-1}" rx="12"/>']

# Legend, shared by the three panels.
x = 32
for mode, name, cls in SERIES:
    out.append(f'<line class="line {cls}" x1="{x}" y1="30" x2="{x+18}" y2="30"/><text class="ink" x="{x+26}" y="34">{name}</text>')
    x += 26 + 6.6 * len(name) + 28

# Memory as connections grow.
X0, X1, Y0, Y1, TOP = 72, 560, 290, 96, 1600
sx = lambda n: X0 + (X1 - X0) * n / 5000
sy = lambda mb: Y0 - (Y0 - Y1) * mb / TOP
out.append('<text class="title" x="32" y="68">Server memory as connections grow</text>'
           '<text x="32" y="86">MB of resident memory at 500 messages per second, one CPU core</text>')
for mb in range(0, TOP + 1, 400):
    out.append(f'<line class="{"axis" if mb == 0 else "grid"}" x1="{X0}" y1="{sy(mb):.1f}" x2="{X1}" y2="{sy(mb):.1f}"/>'
               f'<text x="{X0-10}" y="{sy(mb)+4:.1f}" text-anchor="end">{mb:,}</text>')
for n in (1000, 2500, 5000):
    out.append(f'<text x="{sx(n):.1f}" y="{Y0+20}" text-anchor="middle">{n:,}</text>')
out.append(f'<text x="{X0}" y="{Y0+20}">connections</text>')
for mode, name, cls in SERIES:
    pts = memory[mode]
    out.append(f'<polyline class="line {cls}" points="' + " ".join(f"{sx(n):.1f},{sy(v):.1f}" for n, v in pts) + '"/>')
    out += [f'<circle class="dot {cls}" cx="{sx(n):.1f}" cy="{sy(v):.1f}" r="4.5"><title>{name}: {v:,.0f} MB at {n:,} connections</title></circle>' for n, v in pts]
end = {mode: memory[mode][-1][1] for mode in memory}
nudge = {"plain": 14, "deflate": 4, "tinywire": -6}
for mode, name, cls in SERIES:
    weight = " strong" if mode == "tinywire" else ""
    out.append(f'<text class="ink{weight}" x="{X1+14}" y="{sy(end[mode])+nudge[mode]:.1f}">{name}  ·  {end[mode]:,.0f} MB</text>')
gx, top, bottom = sx(5000) - 34, sy(end["deflate"]) + 8, sy(end["tinywire"]) - 10
out.append(f'<line class="gap" x1="{gx}" y1="{top:.1f}" x2="{gx}" y2="{bottom:.1f}"/>'
           f'<text class="ink strong" x="{gx-10}" y="{(top+bottom)/2+4:.1f}" text-anchor="end">{end["deflate"]/end["tinywire"]:.0f}× less memory</text>')

# Two bar panels: one value per series, bars grow from a shared baseline.
def bars(x, title, subtitle, values, unit):
    out.append(f'<text class="title" x="{x}" y="356">{title}</text><text x="{x}" y="374">{subtitle}</text>')
    base, room, biggest = x + 158, 170, max(values.values())
    for i, (mode, name, cls) in enumerate(SERIES):
        y, w = 392 + i * 30, max(room * values[mode] / biggest, 4)
        weight = " strong" if mode == "tinywire" else ""
        out.append(f'<text class="ink{weight}" x="{x}" y="{y+13}">{name}</text>'
                   f'<path class="bar {cls}" d="M{base},{y}h{w-4:.1f}a4,4 0 0 1 4,4v10a4,4 0 0 1 -4,4h-{w-4:.1f}z"><title>{name}: {values[mode]:,.0f} {unit}</title></path>'
                   f'<text class="ink{weight}" x="{base+w+8:.1f}" y="{y+13}">{values[mode]:,.0f}</text>')
    out.append(f'<line class="axis" x1="{base}" y1="386" x2="{base}" y2="{392+3*30-6}"/>')

bars(32, "Messages per second", "highest rate delivered to 1,000 connections, p99 under 50 ms", rate, "messages per second")
bars(440, "Bytes per message", "real chat messages, as written to the socket", size, "bytes")

out.append("</svg>")
open(os.path.join(here, "..", "docs", "chart.svg"), "w").write("\n".join(out))
print(memory, rate, size)

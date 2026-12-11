# Draws docs/memory.svg from the Node.js scale runs (results/js-fan-*.jsonl).
import json, os
here = os.path.dirname(os.path.abspath(__file__))
rss = {}
for n in (1000, 2500, 5000):
    for l in open(os.path.join(here, "results", f"js-fan-{n}.jsonl")):
        r = json.loads(l)
        if r.get("rate") == 500:
            rss.setdefault((r["mode"], n), []).append(r["rss_mb"])
def pts(mode):
    return sorted((n, sum(v) / len(v)) for (m, n), v in rss.items() if m == mode)
series = [("tinywire", "tinywire", "s1"), ("ws, no compression", "plain", "s0"),
          ("ws + permessage-deflate", "deflate", "s2")]
W, H, X0, X1, Y0, Y1 = 860, 420, 64, 560, 360, 96
XMAX, YMAX = 5000, 1600
sx = lambda n: X0 + (X1 - X0) * n / XMAX
sy = lambda mb: Y0 - (Y0 - Y1) * mb / YMAX
o = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
     f'aria-label="Node.js server memory as connections grow: tinywire stays next to no compression, permessage-deflate grows with every connection">',
     '''<style>
text{font-family:system-ui,-apple-system,"Segoe UI",Helvetica,Arial,sans-serif;font-size:12px;fill:#666}
.t{font-size:15px;font-weight:600;fill:#191919}.l{fill:#191919}
.bg{fill:#fff}.g{stroke:#e7e7e7;stroke-width:1}.ax{stroke:#c2c2c2;stroke-width:1}
.ln{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.dot{stroke:#fff;stroke-width:2}
.s0{stroke:#8a8a8a}.s1{stroke:#257de0}.s2{stroke:#f47230}
.f0{fill:#8a8a8a}.f1{fill:#257de0}.f2{fill:#f47230}
@media (prefers-color-scheme:dark){text{fill:#9c9c9c}.t,.l{fill:#efefef}.bg{fill:#191919}.g{stroke:#303030}
.ax{stroke:#474747}.dot{stroke:#191919}.s0{stroke:#7d7d7d}.s1{stroke:#338ced}.s2{stroke:#e76624}
.f0{fill:#7d7d7d}.f1{fill:#338ced}.f2{fill:#e76624}}
</style>''',
     f'<rect class="bg" width="{W}" height="{H}"/>',
     '<text class="t" x="24" y="30">Node.js server memory as connections grow</text>',
     '<text x="24" y="50">MB of server memory (RSS) · ws 8 on Node 24 · 1 CPU · 500 messages/s · channels = connections / 5</text>']
x = 24
for name, _, cls in series:
    o.append(f'<line class="ln {cls}" x1="{x}" y1="70" x2="{x+18}" y2="70"/><text class="l" x="{x+24}" y="74">{name}</text>')
    x += 24 + 6.6 * len(name) + 26
for mb in range(0, YMAX + 1, 400):
    o.append(f'<line class="{"ax" if mb == 0 else "g"}" x1="{X0}" y1="{sy(mb):.1f}" x2="{X1}" y2="{sy(mb):.1f}"/>'
             f'<text x="{X0-8}" y="{sy(mb)+4:.1f}" text-anchor="end">{mb:,}</text>')
for n in (1000, 2500, 5000):
    o.append(f'<text x="{sx(n):.1f}" y="{Y0+18}" text-anchor="middle">{n:,}</text>')
o.append(f'<text x="{(X0+X1)/2}" y="{Y0+38}" text-anchor="middle">connections</text>')
ends = {}
for name, mode, cls in reversed(series):
    p = pts(mode)
    ends[mode] = p[-1]
    o.append(f'<polyline class="ln {cls}" points="' + " ".join(f"{sx(n):.1f},{sy(v):.1f}" for n, v in p) + '"/>')
    for n, v in p:
        o.append(f'<circle class="dot f{cls[1]}" cx="{sx(n):.1f}" cy="{sy(v):.1f}" r="4"><title>{name}: {v:,.0f} MB at {n:,} connections</title></circle>')
n, v = ends["deflate"]; o.append(f'<text class="l" x="{X1+12}" y="{sy(v)+4:.1f}">ws + permessage-deflate · {v:,.0f} MB</text>')
n, v = ends["tinywire"]; o.append(f'<text class="l" x="{X1+12}" y="{sy(v)-3:.1f}">tinywire · {v:,.0f} MB</text>')
n, v = ends["plain"]; o.append(f'<text class="l" x="{X1+12}" y="{sy(v)+13:.1f}">ws, no compression · {v:,.0f} MB</text>')
o.append("</svg>")
open(os.path.join(here, "..", "docs", "memory.svg"), "w").write("\n".join(o))
print({m: [(n, round(v)) for n, v in pts(m)] for _, m, _ in series})

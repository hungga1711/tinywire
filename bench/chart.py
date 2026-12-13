# Draws the README figures in docs/ from bench/results/.
import json, os

here = os.path.dirname(os.path.abspath(__file__))
load = lambda name: [json.loads(l) for l in open(os.path.join(here, "results", name))]
runs = lambda conns: [r for r in load(f"js-fan-{conns}.jsonl") if "rate" in r]

# mode in the fan-out runs, mode in the one-stream runs, colour class
SERIES = [("plain", "json", "s0"), ("deflate", "deflate stream", "s2"), ("zstd", "zstd stream", "s3"), ("tinywire", "tinywire", "s1")]
FANOUT = ["WebSocket (default)", "ws + permessage-deflate", "ws + JSON + zstd", "ws + tinywire"]
STREAM = ["JSON", "JSON + deflate stream", "JSON + zstd stream", "tinywire"]

STYLE = '''<style>
text{font-family:system-ui,-apple-system,"Segoe UI",Helvetica,Arial,sans-serif;font-size:13px;fill:#666}
.card{fill:#fff;stroke:rgba(11,11,11,.1)}.title{font-size:15px;font-weight:600;fill:#191919}.ink{fill:#191919}.strong{font-weight:600}
.grid{stroke:#e7e7e7}.axis{stroke:#c2c2c2}
.s0{stroke:#8a8a8a;fill:#8a8a8a}.s1{stroke:#257de0;fill:#257de0}.s2{stroke:#f47230;fill:#f47230}.s3{stroke:#00b894;fill:#00b894}
.line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.dot{stroke:#fff;stroke-width:2}.bar{stroke:none}
@media (prefers-color-scheme:dark){text{fill:#9c9c9c}.card{fill:#191919;stroke:rgba(255,255,255,.1)}.title,.ink{fill:#efefef}
.grid{stroke:#303030}.axis{stroke:#474747}
.s0{stroke:#7d7d7d;fill:#7d7d7d}.s1{stroke:#338ced;fill:#338ced}.s2{stroke:#e76624;fill:#e76624}.s3{stroke:#00a888;fill:#00a888}
.line{fill:none}.dot{stroke:#191919}.bar{stroke:none}}
</style>'''
W = 840

def save(name, height, label, body):
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {height}" width="{W}" height="{height}" role="img" aria-label="{label}">',
           STYLE, f'<rect class="card" x=".5" y=".5" width="{W-1}" height="{height-1}" rx="12"/>', *body, "</svg>"]
    open(os.path.join(here, "..", "docs", name), "w").write("\n".join(svg))

fmt = lambda v: f"{v:,.0f}" if v >= 100 else f"{v:,.1f}"

# One bar per series from a shared baseline; returns the y below the panel.
def bars(out, y, title, subtitle, names, values, unit, note=""):
    out.append(f'<text class="title" x="32" y="{y}">{title}</text><text x="32" y="{y+20}">{subtitle}</text>')
    base, room, biggest = 220, 380, max(values)
    for i, (name, v, (_, _, cls)) in enumerate(zip(names, values, SERIES)):
        top, w, last = y + 38 + i * 32, max(room * v / biggest, 4), i == len(names) - 1
        weight = " strong" if last else ""
        out.append(f'<text class="ink{weight}" x="32" y="{top+15}">{name}</text>'
                   f'<path class="bar {cls}" d="M{base},{top}h{w-4:.1f}a4,4 0 0 1 4,4v12a4,4 0 0 1 -4,4h-{w-4:.1f}z"><title>{name}: {fmt(v)} {unit}</title></path>'
                   f'<text class="ink{weight}" x="{base+w+10:.1f}" y="{top+15}">{fmt(v)} {unit}{"  ·  " + note if last and note else ""}</text>')
    bottom = y + 38 + len(names) * 32
    out.append(f'<line class="axis" x1="{base}" y1="{y+32}" x2="{base}" y2="{bottom-6}"/>')
    return bottom

fan = runs(1000)
passed = lambda mode: [r for r in fan if r["mode"] == mode and r["pass"]]
rate = [max(r["rate"] for r in passed(m)) for m, _, _ in SERIES]
size = [next(r["wire_bytes_per_msg"] for r in passed(m) if r["rate"] == 250) for m, _, _ in SERIES]

out = []
h = bars(out, 40, "Messages per second", "Highest rate delivered to 1,000 connections from one CPU core, p99 under 50 ms",
         FANOUT, rate, "msg/s", f"{rate[3]/rate[1]:.0f}× permessage-deflate")
save("throughput.svg", h + 14, "Messages per second: " + ", ".join(f"{n} {fmt(v)}" for n, v in zip(FANOUT, rate)), out)

out = []
h = bars(out, 40, "Bytes per message", "Real chat messages, as written to the socket; smaller is better",
         FANOUT, size, "bytes", f"{100*(1-size[3]/size[1]):.0f}% smaller than permessage-deflate")
save("bytes.svg", h + 14, "Bytes per message: " + ", ".join(f"{n} {fmt(v)}" for n, v in zip(FANOUT, size)), out)

# Server memory as connections grow; zstd per connection was only run at 1,000.
memory = {}
for mode, _, _ in SERIES[:1] + SERIES[1:2] + SERIES[3:]:
    memory[mode] = []
    for conns in (1000, 2500, 5000):
        rss = [r["rss_mb"] for r in runs(conns) if r["mode"] == mode and r["rate"] == 500]
        memory[mode].append((conns, sum(rss) / len(rss)))
memory["zstd"] = [(1000, max(r["rss_mb"] for r in passed("zstd")))]

X0, X1, Y0, Y1, TOP = 72, 540, 330, 130, 1600
sx = lambda n: X0 + (X1 - X0) * n / 5000
sy = lambda mb: Y0 - (Y0 - Y1) * mb / TOP
out = ['<text class="title" x="32" y="40">Server memory as connections grow</text>'
       '<text x="32" y="60">MB of resident memory while broadcasting from one CPU core</text>']
x = 32
for name, (_, _, cls) in zip(FANOUT, SERIES):
    out.append(f'<line class="line {cls}" x1="{x}" y1="88" x2="{x+18}" y2="88"/><text class="ink" x="{x+26}" y="92">{name}</text>')
    x += 26 + 7.2 * len(name) + 24
for mb in range(0, TOP + 1, 400):
    out.append(f'<line class="{"axis" if mb == 0 else "grid"}" x1="{X0}" y1="{sy(mb):.1f}" x2="{X1}" y2="{sy(mb):.1f}"/>'
               f'<text x="{X0-10}" y="{sy(mb)+4:.1f}" text-anchor="end">{mb:,}</text>')
for n in (1000, 2500, 5000):
    out.append(f'<text x="{sx(n):.1f}" y="{Y0+22}" text-anchor="middle">{n:,}</text>')
out.append(f'<text x="{X0}" y="{Y0+22}">connections</text>')
nudge = {"plain": 16, "deflate": 4, "tinywire": -6}
for name, (mode, _, cls) in zip(FANOUT, SERIES):
    pts = memory[mode]
    if len(pts) > 1:
        out.append(f'<polyline class="line {cls}" points="' + " ".join(f"{sx(n):.1f},{sy(v):.1f}" for n, v in pts) + '"/>')
    out += [f'<circle class="dot {cls}" cx="{sx(n):.1f}" cy="{sy(v):.1f}" r="4.5"><title>{name}: {v:,.0f} MB at {n:,} connections</title></circle>' for n, v in pts]
    n, v = pts[-1]
    if mode == "zstd":
        out.append(f'<text class="ink" x="{sx(n):.1f}" y="{sy(v)-14:.1f}" text-anchor="middle">{name}  ·  {v:,.0f} MB</text>')
    else:
        weight = " strong" if mode == "tinywire" else ""
        out.append(f'<text class="ink{weight}" x="{X1+14}" y="{sy(v)+nudge[mode]:.1f}">{name}  ·  {v:,.0f} MB</text>')
save("memory.svg", Y0 + 44, "Server memory as connections grow, for " + ", ".join(FANOUT), out)

# One stream: the last row of each mode is the whole data set.
last = {r["mode"]: r for r in load("js-codec-irc.jsonl")}
col = lambda key: [last[m][key] for _, m, _ in SERIES]
n = last["tinywire"]["messages"]
out = []
y = bars(out, 40, "Bytes per message", f"{n:,} real chat messages on one stream, Node.js", STREAM, col("bytes_per_msg"), "bytes")
y = bars(out, y + 30, "Time to encode a message", "Microseconds on the server", STREAM, col("enc_us"), "µs")
y = bars(out, y + 30, "Time to decode a message", "Microseconds on the client", STREAM, col("dec_us"), "µs",
         f'{last["deflate stream"]["dec_us"]/last["tinywire"]["dec_us"]:.0f}× faster than deflate')
save("per-message.svg", y + 14, "Bytes, encode time and decode time per message for " + ", ".join(STREAM), out)
print(rate, size, memory, {k: col(k) for k in ("bytes_per_msg", "enc_us", "dec_us")})

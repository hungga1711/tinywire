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
.axis{stroke:#c2c2c2}
.s0{stroke:#8a8a8a;fill:#8a8a8a}.s1{stroke:#257de0;fill:#257de0}.s2{stroke:#f47230;fill:#f47230}.s3{stroke:#00b894;fill:#00b894}
.bar{stroke:none}
@media (prefers-color-scheme:dark){text{fill:#9c9c9c}.card{fill:#191919;stroke:rgba(255,255,255,.1)}.title,.ink{fill:#efefef}
.axis{stroke:#474747}
.s0{stroke:#7d7d7d;fill:#7d7d7d}.s1{stroke:#338ced;fill:#338ced}.s2{stroke:#e76624;fill:#e76624}.s3{stroke:#00a888;fill:#00a888}
}
</style>'''
W = 840

def save(name, height, label, body):
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {height}" width="{W}" height="{height}" role="img" aria-label="{label}">',
           STYLE, f'<rect class="card" x=".5" y=".5" width="{W-1}" height="{height-1}" rx="12"/>', *body, "</svg>"]
    open(os.path.join(here, "..", "docs", name), "w").write("\n".join(svg))

fmt = lambda v: f"{v:,}" if isinstance(v, int) else f"{v:,.0f}" if v >= 100 else f"{v:,.1f}"

# One bar per series from a shared baseline; returns the y below the panel.
def bars(out, y, title, subtitle, names, values, unit, note="", series=None, scale=None):
    out.append(f'<text class="title" x="32" y="{y}">{title}</text><text x="32" y="{y+20}">{subtitle}</text>')
    base, room, biggest = 220, 380, scale or max(values)
    for i, (name, v, (_, _, cls)) in enumerate(zip(names, values, series or SERIES)):
        top, w, last = y + 38 + i * 32, max(room * v / biggest, 4), i == len(names) - 1
        weight = " strong" if last else ""
        out.append(f'<text class="ink{weight}" x="32" y="{top+15}">{name}</text>'
                   f'<path class="bar {cls}" d="M{base},{top}h{w-4:.1f}a4,4 0 0 1 4,4v12a4,4 0 0 1 -4,4h-{w-4:.1f}z"><title>{name}: {fmt(v)} {unit}</title></path>'
                   f'<text class="ink{weight}" x="{base+w+10:.1f}" y="{top+15}">{fmt(v)}{"" if unit == "%" else " "}{unit}{"  ·  " + note if last and note else ""}</text>')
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

# CPU and memory at 250 messages per second, the highest rate all four pass.
at250 = [next(r for r in passed(m) if r["rate"] == 250) for m, _, _ in SERIES]
cpu, ram = [round(r["cpu_pct"]) for r in at250], [r["rss_mb"] for r in at250]
load_note = "1,000 connections at 250 messages per second, the highest rate all four keep up with"
out = []
h = bars(out, 40, "Server CPU", "Percent of one core; " + load_note, FANOUT, cpu, "%", f"{cpu[1]/cpu[3]:.0f}× less than permessage-deflate")
save("cpu.svg", h + 14, "Server CPU: " + ", ".join(f"{n} {v:.0f}%" for n, v in zip(FANOUT, cpu)), out)
out = []
h = bars(out, 40, "Server RAM", "MB of resident memory; " + load_note, FANOUT, ram, "MB", f"{ram[1]/ram[3]:.0f}× less than permessage-deflate")
save("ram.svg", h + 14, "Server RAM: " + ", ".join(f"{n} {v:.0f} MB" for n, v in zip(FANOUT, ram)), out)

# Server RAM as connections grow, at 500 messages per second. zstd per
# connection does not keep up with that rate, so it is not in this figure.
mean = lambda conns, mode: round(sum(v := [r["rss_mb"] for r in runs(conns) if r["mode"] == mode and r["rate"] == 500]) / len(v))
sizes = {conns: [mean(conns, m) for m in ("plain", "deflate", "tinywire")] for conns in (1000, 2500, 5000)}
out, y = [], 40
for conns, mb in sizes.items():
    y = bars(out, y, f"Server RAM with {conns:,} connections", "MB of resident memory at 500 messages per second, one CPU core",
             FANOUT[:2] + FANOUT[3:], mb, "MB", f"{mb[1]/mb[2]:.0f}× less than permessage-deflate", SERIES[:2] + SERIES[3:],
             max(map(max, sizes.values()))) + 30
save("memory.svg", y - 16, "Server RAM with 1,000, 2,500 and 5,000 connections", out)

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
print(rate, size, {k: col(k) for k in ("bytes_per_msg", "enc_us", "dec_us")})

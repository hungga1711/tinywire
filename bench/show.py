# Prints a results file from go.sh or node.sh, one line per run.
import json, sys
for line in open(sys.argv[1]):
    r = json.loads(line)
    who = f"{r.get('label', ''):14}{r['mode']:9} conns={r['conns']:<6}"
    if 'error' in r:
        print(who, 'ERROR', r['error'][:90])
    elif r.get('out_of_memory') or r.get('oom_killed'):
        print(who, 'OUT OF MEMORY')
    elif 'rate' in r:
        ms = r['p99_us'] / 1000 if 'p99_us' in r else r['p99_ms']
        size = r.get('bytes_per_msg', r.get('wire_bytes_per_msg'))
        print(f"{who} rate={r['rate']:<6} {'pass' if r['pass'] else 'FAIL'} p99={ms:7.1f}ms bytes/msg={size:6.1f} "
              f"cpu={r['cpu_pct']:5.1f}% {r['cpu_us_per_msg']:5.1f}us/msg rss={r['rss_mb']:7.1f}MB "
              f"short={r['short']} mismatches={r['verify_errs']} {r['first_err']}")

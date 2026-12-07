import re
p = "src/worker.py"
lines = open(p).read().split("\n")
pa = next((i for i, l in enumerate(lines) if re.match(r"\s*args\s*=.*parse_args\(\)", l)), None)
if pa is None:
    raise SystemExit("could not find 'args = ... parse_args()' - paste sed -n 1,60p src/worker.py")
lines = [l for i, l in enumerate(lines) if not (i < pa and "EventLog(" in l and "log = " in l)]
pa = next(i for i, l in enumerate(lines) if re.match(r"\s*args\s*=.*parse_args\(\)", l))
lines = [l for i, l in enumerate(lines) if not (i > pa and re.match(r"\s*log\s*=\s*EventLog\(", l))]
text = "\n".join(lines)
text = re.sub(r"log\s*=\s*EventLog\(\s*\n\s*f\"[^\n]*\"\n\s*\)\n?", "", text)
lines = text.split("\n")
pa = next(i for i, l in enumerate(lines) if re.match(r"\s*args\s*=.*parse_args\(\)", l))
if not any('"--id"' in l for l in lines):
    k = next((i for i, l in enumerate(lines) if '"--log-dir"' in l), pa - 1)
    lines.insert(k + 1, 'parser.add_argument("--id", type=int, default=0)   # log-file label only')
    pa += 1
lines.insert(pa + 1, 'log = EventLog(f"{args.log_dir}/worker{args.id}_events.csv")')
open(p, "w").write("\n".join(lines))
print("worker.py patched")

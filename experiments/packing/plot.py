# Draw the packing study's results (README.md) as one plot
# of box plots: for each shape, the time to ready and the run time at each
# problem size (the job's wall time), each divided by its median on one
# instance. A box spans the
# quartiles with a line at the median; whiskers reach the lowest and highest
# value. Time to ready has one value per trial, run time one per run.
#
#   python3 plot.py packing-aws.svg results/aws results/aws-small
#
# SHAPES names the shape directories, largest first, for another cloud, and
# VCPUS the vCPUs of every shape (default 64):
#
#   SHAPES="e2-standard-32 e2-standard-16 e2-standard-8 e2-standard-4 e2-standard-2" VCPUS=32 \
#     PROCESSORS=1 python3 plot.py packing-gcp.svg results/gcp
#
# PROCESSORS=1 is for a cloud that does not give every node the same
# processor: wall time is then drawn as one point per run, coloured by the
# processors of that trial's nodes (from lscpu-all.txt), instead of a box.
#
# plot-gcp.py draws Google's two families as one figure with this script.
#
# The EFA arm (hpc7a) keeps both problem sizes and both networks in one trial,
# as labelled runs, and two images that do not differ. A results argument may
# therefore be several directories joined by "+", and "@" then a pattern for
# the run files to read. PARTIAL=1 keeps a shape that has no runs (drawn as
# "never supplied"), NOREADY=1 leaves out time to ready, NOTES gives a line
# under each shape, and UNIT the word for VCPUS:
#
#   SHAPES="hpc7a-96xlarge hpc7a-48xlarge hpc7a-24xlarge hpc7a-12xlarge" VCPUS=192 UNIT=cores \
#     PARTIAL=1 NOREADY=1 NOTES="supplied 10 of 10 times|8 of 23|3 of 46|0 of 34" \
#     YRANGE="0.7 1.3" python3 plot.py packing-aws-efa.svg \
#     "results/aws-hpc7a+results/aws-hpc7a-old-image@run-[es][fh][am]-large-*.out" \
#     "results/aws-hpc7a+results/aws-hpc7a-old-image@run-[es][fh][am]-small-*.out"
import glob, json, math, os, re, statistics, sys

out, roots = sys.argv[1], sys.argv[2:]
names = os.environ.get("SHAPES", "c7i-16xlarge c7i-8xlarge c7i-4xlarge c7i-2xlarge c7i-xlarge").split()
shapes = [(s, 2 ** i) for i, s in enumerate(names)]
ready = {s: [] for s, _ in shapes}
BYCPU = bool(os.environ.get("PROCESSORS"))
GROUPS = [("all AMD", "#00b894"), ("AMD with one or two Intel nodes", "#f2a600"), ("all or nearly all Intel", "#e0392b")]
points = {s: [] for s, _ in shapes}  # (wall time, group) per run, first root only


def group(logs):
    # Which processors a trial's nodes were: 0 all AMD, 1 some Intel, 2 mostly Intel.
    try:
        cpus = re.findall(r"^\d+: Model name:\s*(.*)", open(logs + "/lscpu-all.txt").read(), re.M)
    except OSError:
        cpus = []
    if not cpus:
        cpus = re.findall(r"Model name:\s*(.*)", open(logs + "/lscpu.txt").read())
    intel = sum("Intel" in c for c in cpus) / len(cpus)
    return 0 if intel == 0 else 1 if intel <= 0.5 else 2


series = []
PARTIAL = bool(os.environ.get("PARTIAL"))
counted = set()
for root in roots:
    loops, atoms, cells = {s: [] for s, _ in shapes}, None, ""
    dirs, _, pattern = root.partition("@")
    for s, _ in shapes:
        for f in sorted(x for d in dirs.split("+") for x in glob.glob(f"{d}/{s}/[0-9]*.json")):
            d = json.load(open(f))
            if d.get("flux_ready_s") is not None and f not in counted:
                counted.add(f)
                ready[s].append(d["flux_ready_s"])
            for o in sorted(glob.glob(f[:-5] + ".logs/" + (pattern or "run-*.out"))):
                body = open(o, errors="replace").read().split("FLUXSEC json")[0]
                m = re.search(r"^Loop time of ([\d.]+) on \d+ procs for \d+ steps with (\d+) atoms", body, re.M)
                # The job's wall time as flux-secretary reports it: launch, MPI
                # start-up, setting up the system, and the loop.
                w = re.search(r"FLUXSEC attempt status=ok.*?runtime_s=([\d.]+)", open(o, errors="replace").read())
                if m and w:
                    loops[s].append(float(w.group(1)))
                    if BYCPU and root == roots[0]:
                        points[s].append((float(w.group(1)), group(f[:-5] + ".logs")))
                    atoms = int(m.group(2))
                    m = re.search(r"Replication is creating a (\d+)x(\d+)x(\d+)", body)
                    cells = "x={}, y={}, z={}".format(*m.groups()) if m else ""
    series.append((f"Wall time, {atoms:,} atoms", cells, loops))
if not os.environ.get("NOREADY"):
    series.insert(0, ("Time to ready", "request to Flux accepting jobs", ready))
series = [(n, c, d) for n, c, d in series if d[shapes[0][0]] and (PARTIAL or all(d[s] for s, _ in shapes))]


def quartiles(v):
    q = statistics.quantiles(v, n=4, method="inclusive")
    return min(v), q[0], q[1], q[2], max(v)


INK, INK2, GRID, AXIS, SURF = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#ffffff"
COLORS = ["#257de0", "#f47230", "#00b894", "#f2a600"]
if os.environ.get("NOREADY"):
    COLORS = COLORS[1:]  # each problem size keeps its colour
W, H, L, R, T, B = 820, 456 + 24 * BYCPU, 64, 20, 80 + 24 * BYCPU, 70
font = 'font-family="Helvetica, Arial, sans-serif"'
rel = []
for name, note, d in series:
    base = statistics.median(d[shapes[0][0]])
    rel.append((name, base, [[x / base for x in quartiles(d[s])] if d[s] else None for s, _ in shapes], note))
if BYCPU:
    lx = L
    o_cpu = [f'<text x="{lx}" y="70" font-size="12" fill="{INK}">One point per run, by the processors of its nodes:</text>']
    lx += 312
    for g, c in GROUPS:
        o_cpu.append(f'<circle cx="{lx + 5}" cy="66" r="4.5" fill="{c}" fill-opacity="0.75" stroke="{c}"/>')
        o_cpu.append(f'<text x="{lx + 15}" y="70" font-size="12" fill="{INK}">{g}</text>')
        lx += 15 + len(g) * 6.1 + 16
lo = min(p[0] for _, _, pts, _ in rel for p in pts if p)
hi = max(p[4] for _, _, pts, _ in rel for p in pts if p)
y0, y1 = math.floor(lo * 10) / 10, math.ceil(hi * 10) / 10
if os.environ.get("YRANGE"):  # e.g. "0.9 1.9", so that two figures share a scale
    y0, y1 = map(float, os.environ["YRANGE"].split())
band = (W - L - R) / len(shapes)
BW, STEP = 26, 34
X = lambda i, k: L + band * (i + 0.5) + (k - (len(rel) - 1) / 2) * STEP
Y = lambda v: H - B - (H - B - T) * (v - y0) / (y1 - y0)
o = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" {font}>',
     f'<rect width="{W}" height="{H}" fill="{SURF}"/>']
# Legend: one swatch per series, with its median on one instance in seconds.
lx = L
for k, (name, base, _, n) in enumerate(rel):
    label = f"{name} ({base:.0f} s)"
    if BYCPU and k:
        o.append(f'<text x="{lx}" y="29" font-size="12" fill="{INK}">{label}</text>')
        o.append(f'<text x="{lx}" y="46" font-size="11.5" fill="{INK2}">{n}</text>')
        o.extend(o_cpu)
        continue
    o.append(f'<rect x="{lx}" y="18" width="12" height="12" rx="2" fill="{COLORS[k]}" fill-opacity="0.35" stroke="{COLORS[k]}" stroke-width="1.5"/>')
    o.append(f'<text x="{lx + 18}" y="29" font-size="12" fill="{INK}">{label}</text>')
    o.append(f'<text x="{lx + 18}" y="46" font-size="11.5" fill="{INK2}">{n}</text>')
    lx += 18 + max(len(label), len(n)) * 6.1 + 22
t = y0
while t <= y1 + 1e-9:
    one = abs(t - 1) < 1e-9
    o.append(f'<line x1="{L}" x2="{W - R}" y1="{Y(t):.1f}" y2="{Y(t):.1f}" stroke="{AXIS if one else GRID}" stroke-width="1"/>')
    o.append(f'<text x="{L - 8}" y="{Y(t) + 4:.1f}" font-size="12" fill="{INK2}" text-anchor="end">{t:.1f}</text>')
    t = round(t + 0.1, 1)
notes = os.environ.get("NOTES", "").split("|") if os.environ.get("NOTES") else None
for i, (s, n) in enumerate(shapes):
    cx = L + band * (i + 0.5)
    o.append(f'<text x="{cx:.1f}" y="{H - B + 20}" font-size="12.5" fill="{INK}" text-anchor="middle">{n} × {s.replace("-", ".", 1) if s.startswith(("c7i", "hpc7a")) else s}</text>')
    if notes:
        o.append(f'<text x="{cx:.1f}" y="{H - B + 37}" font-size="11.5" fill="{INK2}" text-anchor="middle">{notes[i]}</text>')
    if not any(pts[i] for _, _, pts, _ in rel):
        o.append(f'<text x="{cx:.1f}" y="{(T + H - B) / 2 - 14:.1f}" font-size="12.5" fill="{INK2}" text-anchor="middle">never supplied</text>')
vcpus = os.environ.get("VCPUS", "64")
o.append(f'<text x="{(L + W - R) / 2}" y="{H - B + (60 if notes else 46)}" font-size="12.5" fill="{INK2}" text-anchor="middle">Instances × type ({vcpus} {os.environ.get("UNIT", "vCPUs")} in every case)</text>')
o.append(f'<text transform="translate(18 {(T + H - B) / 2}) rotate(-90)" font-size="12.5" fill="{INK2}" text-anchor="middle">Time relative to one instance</text>')
for k, (name, base, pts, _) in enumerate(rel):
    c = COLORS[k]
    for i, p in enumerate(pts):
        if not p:
            continue
        mn, q1, med, q3, mx = p
        x = X(i, k)
        if BYCPU and k:
            v = points[shapes[i][0]]
            for j, (w, g) in enumerate(v):
                o.append(f'<circle cx="{x + (j - (len(v) - 1) / 2) * 3:.1f}" cy="{Y(w / base):.1f}" r="4" fill="{GROUPS[g][1]}" fill-opacity="0.75" stroke="{GROUPS[g][1]}"><title>{name}: {w:.1f} s, {GROUPS[g][0]}</title></circle>')
            continue
        o.append(f'<line x1="{x:.1f}" x2="{x:.1f}" y1="{Y(mn):.1f}" y2="{Y(mx):.1f}" stroke="{c}" stroke-width="1.5"/>')
        for v in (mn, mx):
            o.append(f'<line x1="{x - 5:.1f}" x2="{x + 5:.1f}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" stroke="{c}" stroke-width="1.5"/>')
        h = max(Y(q1) - Y(q3), 2)
        o.append(f'<rect x="{x - BW / 2:.1f}" y="{Y(q3):.1f}" width="{BW}" height="{h:.1f}" rx="2" fill="{SURF}"/>')
        o.append(f'<rect x="{x - BW / 2:.1f}" y="{Y(q3):.1f}" width="{BW}" height="{h:.1f}" rx="2" fill="{c}" fill-opacity="0.35" stroke="{c}" stroke-width="1.5"><title>{name}: median {med * base:.1f} s, quartiles {q1 * base:.1f} to {q3 * base:.1f} s</title></rect>')
        o.append(f'<line x1="{x - BW / 2:.1f}" x2="{x + BW / 2:.1f}" y1="{Y(med):.1f}" y2="{Y(med):.1f}" stroke="{INK}" stroke-width="2"/>')
o.append("</svg>")
open(out, "w").write("\n".join(o) + "\n")
print("wrote", out)
for name, base, pts, n in rel:
    print(f"  {name} ({n}): " + ", ".join(f"{p[2] * base:.1f}s [{p[1] * base:.1f}-{p[3] * base:.1f}]" for p in pts if p))

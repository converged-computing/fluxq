# Draw the packing study's results (docs/experiments/packing.md) as one plot
# of box plots: for each shape, the time to ready and the run time at each
# problem size (the job's wall time), each divided by its median on one
# instance. A box spans the
# quartiles with a line at the median; whiskers reach the lowest and highest
# value. Time to ready has one value per trial, run time one per run.
#
#   python3 hack/packing-plot.py docs/experiments/packing-aws.svg results/aws results/aws-small
#
# SHAPES names the shape directories, largest first, for another cloud.
import glob, json, math, os, re, statistics, sys

out, roots = sys.argv[1], sys.argv[2:]
names = os.environ.get("SHAPES", "c7i-16xlarge c7i-8xlarge c7i-4xlarge c7i-2xlarge c7i-xlarge").split()
shapes = [(s, 2 ** i) for i, s in enumerate(names)]
ready = {s: [] for s, _ in shapes}
series = []
for root in roots:
    loops, atoms, cells = {s: [] for s, _ in shapes}, None, ""
    for s, _ in shapes:
        for f in sorted(glob.glob(f"{root}/{s}/[0-9]*.json")):
            d = json.load(open(f))
            if d.get("flux_ready_s") is not None:
                ready[s].append(d["flux_ready_s"])
            for o in sorted(glob.glob(f[:-5] + ".logs/run-*.out")):
                body = open(o, errors="replace").read().split("FLUXSEC json")[0]
                m = re.search(r"^Loop time of ([\d.]+) on \d+ procs for \d+ steps with (\d+) atoms", body, re.M)
                # The job's wall time as flux-secretary reports it: launch, MPI
                # start-up, setting up the system, and the loop.
                w = re.search(r"FLUXSEC attempt status=ok.*?runtime_s=([\d.]+)", open(o, errors="replace").read())
                if m and w:
                    loops[s].append(float(w.group(1)))
                    atoms = int(m.group(2))
                    m = re.search(r"Replication is creating a (\d+)x(\d+)x(\d+)", body)
                    cells = "x={}, y={}, z={}".format(*m.groups()) if m else ""
    series.append((f"Wall time, {atoms:,} atoms", cells, loops))
series.insert(0, ("Time to ready", "request to Flux accepting jobs", ready))
series = [(n, c, d) for n, c, d in series if all(d[s] for s, _ in shapes)]


def quartiles(v):
    q = statistics.quantiles(v, n=4, method="inclusive")
    return min(v), q[0], q[1], q[2], max(v)


INK, INK2, GRID, AXIS, SURF = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#ffffff"
COLORS = ["#257de0", "#f47230", "#00b894", "#f2a600"]
W, H, L, R, T, B = 820, 456, 64, 20, 80, 70
font = 'font-family="Helvetica, Arial, sans-serif"'
rel = []
for name, note, d in series:
    base = statistics.median(d[shapes[0][0]])
    rel.append((name, base, [[x / base for x in quartiles(d[s])] for s, _ in shapes], note))
lo = min(p[0] for _, _, pts, _ in rel for p in pts)
hi = max(p[4] for _, _, pts, _ in rel for p in pts)
y0, y1 = math.floor(lo * 10) / 10, math.ceil(hi * 10) / 10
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
for i, (s, n) in enumerate(shapes):
    cx = L + band * (i + 0.5)
    o.append(f'<text x="{cx:.1f}" y="{H - B + 20}" font-size="12.5" fill="{INK}" text-anchor="middle">{n} × {s.replace("-", ".", 1)}</text>')
o.append(f'<text x="{(L + W - R) / 2}" y="{H - B + 46}" font-size="12.5" fill="{INK2}" text-anchor="middle">Instances × type (64 vCPUs in every case)</text>' if names[0].startswith("c7i") else
         f'<text x="{(L + W - R) / 2}" y="{H - B + 46}" font-size="12.5" fill="{INK2}" text-anchor="middle">Instances × type</text>')
o.append(f'<text transform="translate(18 {(T + H - B) / 2}) rotate(-90)" font-size="12.5" fill="{INK2}" text-anchor="middle">Time relative to one instance</text>')
for k, (name, base, pts, _) in enumerate(rel):
    c = COLORS[k]
    for i, (mn, q1, med, q3, mx) in enumerate(pts):
        x = X(i, k)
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
    print(f"  {name} ({n}): " + ", ".join(f"{p[2] * base:.1f}s [{p[1] * base:.1f}-{p[3] * base:.1f}]" for p in pts))

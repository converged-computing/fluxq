# Summarize the packing study (README.md): for each shape,
# the median and range of each phase, the LAMMPS loop time and its parts, the
# zones and processor the nodes were, and what the trials cost.
#
#   python3 summary.py results/aws
#   SHAPES="e2-standard-32 e2-standard-16 e2-standard-8 e2-standard-4 e2-standard-2" \
#     PRICE=1.072 python3 summary.py results/gcp
#
# SHAPES names the shape directories, largest first; PRICE is dollars an hour
# for a whole shape.
import json,glob,os,re,statistics as st,sys,datetime as D
from collections import Counter,defaultdict
root=sys.argv[1]
shapes=os.environ.get('SHAPES','c7i-16xlarge c7i-8xlarge c7i-4xlarge c7i-2xlarge c7i-xlarge').split()
price=float(os.environ.get('PRICE','2.856'))
p=lambda t:D.datetime.fromisoformat(t.replace('Z','+00:00'))
rows=defaultdict(list); out=Counter()
for s in shapes:
    for f in sorted(glob.glob(f'{root}/{s}/[0-9]*.json')):
        d=json.load(open(f)); out[d['outcome']]+=1
        L=f[:-5]+'.logs'; r=dict(d); r['f']=f
        loops=[];comm=[];att=[];modify=[];pair=[];use=[];wall=[]
        for o in sorted(glob.glob(L+'/run-*.out')):
            t=open(o,errors='replace').read()
            body=t.split('FLUXSEC json')[0]
            m=re.search(r'^Loop time of ([\d.]+)',body,re.M); loops.append(float(m.group(1)) if m else None)
            for name,lst in (('Comm',comm),('Modify',modify),('Pair',pair)):
                m=re.search(rf'^{name}\s+\|\s*[\d.e+-]+\s*\|\s*([\d.e+-]+)',body,re.M); lst.append(float(m.group(1)) if m else None)
            m=re.search(r'^([\d.]+)% CPU use',body,re.M); use.append(float(m.group(1)) if m else None)
            m=re.search(r'FLUXSEC attempt status=ok.*?runtime_s=([\d.]+)',t); wall.append(float(m.group(1)) if m else None)
            m=re.search(r'FLUXSEC result status=(\S+) rc=(\S+) attempts=(\d+)',t); att.append(m.groups() if m else None)
        r.update(loops=loops,comm=comm,att=att,modify=modify,pair=pair,use=use,wall=wall)
        try:
            n=json.load(open(L+'/nodes.json'))['items']
            r['zones']=Counter(x['metadata']['labels'].get('topology.kubernetes.io/zone') for x in n)
            c=[p(x['metadata']['creationTimestamp']) for x in n]; rd=[p([k for k in x['status']['conditions'] if k['type']=='Ready'][0]['lastTransitionTime']) for x in n]
            r['rspan']=(max(rd)-min(rd)).total_seconds(); r['types']=Counter(x['metadata']['labels'].get('node.kubernetes.io/instance-type') for x in n)
        except Exception as e: r['zones']=str(e)
        try:
            r['cpu']=re.search(r'Model name:\s*(.*)',open(L+'/lscpu.txt').read()).group(1)
        except Exception: r['cpu']=None
        try:
            r['cpus']=Counter(m.strip() for m in re.findall(r'^\d+: Model name:\s*(.*)',open(L+'/lscpu-all.txt').read(),re.M))
        except Exception: r['cpus']=Counter()
        try:
            pods=json.load(open(L+'/pods.json'))['items']; r['perNode']=Counter(Counter(x['spec']['nodeName'] for x in pods).values())
        except Exception: pass
        rows[s].append(r)
print('outcomes',dict(out))
def ms(v):
    v=[x for x in v if x is not None]
    return f"{st.median(v):6.1f} [{min(v):.1f}-{max(v):.1f}] n={len(v)}" if v else '-'
print(f"{'shape':13} {'nodes_ready':28} {'pods_ready':28} {'flux_ready':28} {'teardown':26} {'billed':28}")
for s in shapes:
    R=rows[s]
    print(f"{s:13} {ms([r.get('nodes_ready_s') for r in R]):28} {ms([r.get('pods_ready_s') for r in R]):28} {ms([r.get('flux_ready_s') for r in R]):28} {ms([r['billed_until_s']-r['up_s'] for r in R]):26} {ms([r['billed_until_s'] for r in R]):28}")
print()
for s in shapes:
    R=rows[s]
    L=[x for r in R for x in r['loops']]; C=[100*c/l for r in R for c,l in zip(r['comm'],r['loops']) if c and l]
    first=[r['loops'][0] for r in R if r['loops'] and r['loops'][0]]; rest=[x for r in R for x in r['loops'][1:] if x]
    print(f"{s:13} loop {ms(L):30} comm% {ms(C):26} pair {ms([x for r in R for x in r['pair']]):26} modify {ms([x for r in R for x in r['modify']]):26}")
    print(f"{'':13} wall {ms([x for r in R for x in r['wall']]):30} cpu-use% {ms([x for r in R for x in r['use']]):26} ")
    print(f"{'':13} processors of every node, per trial (with that trial's median loop): {[(dict(r['cpus']) or r['cpu'], round(st.median([x for x in r['loops'] if x]),1)) for r in R]}")
    print(f"{'':13} per-trial median loop: {[round(st.median([x for x in r['loops'] if x]),1) for r in R]} first-run {ms(first)} later {ms(rest)}")
    print(f"{'':13} attempts {Counter(a for r in R for a in r['att'])} zones {sum((r['zones'] for r in R if isinstance(r['zones'],Counter)),Counter())} cpu {Counter(r['cpu'] for r in R)} perNode {sum((r.get('perNode',Counter()) for r in R),Counter())} rspan {ms([r.get('rspan') for r in R])}")
tot=sum(r['billed_until_s']*price/3600 for s in shapes for r in rows[s]); print('trial cost $%.2f'%tot, 'trials',sum(len(rows[s]) for s in shapes))
ts=[r['requested_at'] for s in shapes for r in rows[s]]; print('span h', (max(ts)-min(ts))/3600)

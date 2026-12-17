import json, csv, math, re, unicodedata, collections, difflib
D=json.load(open('atsk/osm/busstops.json'))
nodes={e['id']:e for e in D if e['type']=='node'}
inway={n for e in D if e['type']=='way' for n in e['nodes']}
A=list(csv.DictReader(open('atsk/source/atsk_stops.txt')))
A=[a for a in A if a['stop_id']]
KAZU='hr:KaŽu_IDE_BUS'
def dist(a,b,c,d): return math.hypot((a-c)*111132, (b-d)*111320*math.cos(math.radians(a)))
def nn(s):
    s=unicodedata.normalize('NFKD',s.lower()); s=''.join(c for c in s if not unicodedata.combining(c))
    s=re.sub(r'\(\?\)','',s); return re.sub(r'[^a-z0-9]+',' ',s).strip()
def sim(a,b):
    a,b=nn(a),nn(b)
    if not a or not b: return 0
    return difflib.SequenceMatcher(None,a,b).ratio()
cand=[n for n in nodes.values() if n['tags'].get('public_transport')!='stop_position' and n['id'] not in inway
      and (n['tags'].get('highway')=='bus_stop' or n['tags'].get('public_transport')=='platform')]
pairs=[]
for a in A:
    la,lo=float(a['stop_lat']),float(a['stop_lon'])
    for n in cand:
        d=dist(la,lo,n['lat'],n['lon'])
        if d>120: continue
        nm=n['tags'].get('name','')
        s=sim(a['stop_name'],nm) if nm else 0
        # accept: close, or a bit further with a similar name
        if d<=25 or (d<=60 and (s>=0.6 or not nm)) or (d<=120 and s>=0.8):
            pairs.append((d-40*s,d,s,a['stop_id'],n['id']))
m,used={},set()
for sc,d,s,sid,nid in sorted(pairs):
    if sid in m or nid in used: continue
    m[sid]=(nid,d,s); used.add(nid)
json.dump({k:list(v) for k,v in m.items()},open('match.json','w'))
print('ATSK',len(A),'matched',len(m),'new',len(A)-len(m))
kazu=[n for n in nodes.values() if n['tags'].get('network','').find(KAZU)>=0]
print('kazu',len(kazu),'kazu matched',sum(1 for n in kazu if n['id'] in used))
byid={a['stop_id']:a for a in A}
print('--- matched, sorted by distance')
for sid,(nid,d,s) in sorted(m.items(),key=lambda x:-x[1][1])[:40]:
    t=nodes[nid]['tags']; print(f"{sid:>4} {byid[sid]['stop_name'][:30]:30} -> {nid} {t.get('name','<bez jména>')[:28]:28} {t.get('network','')[:25]:25} ref={t.get('ref','')} {d:.0f}m s={s:.2f}")
print('--- in ways (skipped):', sum(1 for n in nodes.values() if n['id'] in inway and n['tags'].get('highway')=='bus_stop'))
print('=== ATSK new stops with a way-node bus_stop within 30 m')
wn=[n for n in nodes.values() if n['id'] in inway and n['tags'].get('highway')=='bus_stop']
cnt=0
for a in A:
    if a['stop_id'] in m: continue
    la,lo=float(a['stop_lat']),float(a['stop_lon'])
    near=[(dist(la,lo,n['lat'],n['lon']),n) for n in wn]
    near=[x for x in near if x[0]<=30]
    if near:
        cnt+=1
        d,n=min(near,key=lambda x:x[0])
if True: print(cnt)
print('=== unmatched nodes within 40 m of a NEW ATSK stop')
c2=0
for a in A:
    if a['stop_id'] in m: continue
    la,lo=float(a['stop_lat']),float(a['stop_lon'])
    for n in cand:
        if n['id'] in used: continue
        d=dist(la,lo,n['lat'],n['lon'])
        if d<=40: c2+=1; print(' ',a['stop_id'],a['stop_name'],'~',n['id'],n['tags'].get('name'),n['tags'].get('network'),round(d))
print(c2)

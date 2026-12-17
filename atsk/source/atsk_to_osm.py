# Spusť z kořene repa: python3 atsk/source/atsk_to_osm.py  (po osm_stops.py busstops atsk) -> atsk/osm/atsk_josm.osm + report.md
import json, xml.sax.saxutils as su
exec(open('atsk/source/match.py').read().split("print('ATSK'")[0])
NET='hr:ATSK'
def setnet(t):
    nets=[x.strip() for x in t.get('network','').split(';') if x.strip()]
    nets=[NET if x==KAZU else x for x in nets]
    if NET not in nets: nets.append(NET)
    out=[]
    [out.append(x) for x in nets if x not in out]
    t['network']=';'.join(out)
mod={}   # id -> (lat, lon, tags, version)
new=[]
rep=[]
wn=[n for n in nodes.values() if n['id'] in inway and n['tags'].get('highway')=='bus_stop']
for a in A:
    la,lo=float(a['stop_lat']),float(a['stop_lon'])
    sid=a['stop_id']
    if sid in m:
        nid,d,s=m[sid]; n=nodes[nid]; t=dict(n['tags'])
        old=(t.get('name',''),t.get('ref',''))
        t.update({'name':a['stop_name'],'ref':sid,'highway':'bus_stop','public_transport':'platform','bus':'yes'})
        setnet(t)
        mod[nid]=(la,lo,t,n['version'])
        rep.append(('upraveno',sid,a['stop_name'],nid,old[0],old[1],round(d)))
    else:
        new.append((la,lo,{'name':a['stop_name'],'ref':sid,'highway':'bus_stop','public_transport':'platform','bus':'yes','network':NET}))
        near=[(dist(la,lo,n['lat'],n['lon']),n) for n in wn]
        near=[x for x in near if x[0]<=30]
        if near:
            d,n=min(near,key=lambda x:x[0])
            if n['id'] not in mod:
                t=dict(n['tags']); t.pop('highway',None)
                t.update({'public_transport':'stop_position','bus':'yes'})
                if KAZU in t.get('network',''): setnet(t)
                mod[n['id']]=(n['lat'],n['lon'],t,n['version'])
                rep.append(('silnice',sid,a['stop_name'],n['id'],n['tags'].get('name',''),n['tags'].get('ref',''),round(d)))
        rep.append(('nová',sid,a['stop_name'],'','','',''))
for n in nodes.values():
    if KAZU in n['tags'].get('network','') and n['id'] not in mod:
        t=dict(n['tags']); setnet(t); mod[n['id']]=(n['lat'],n['lon'],t,n['version'])
        rep.append(('jen network',n['tags'].get('ref',''),n['tags'].get('name',''),n['id'],'','',''))
o=["<?xml version='1.0' encoding='UTF-8'?>","<osm version='0.6' generator='gtfs-rehost atsk' upload='true'>"]
def tx(t): return ''.join(f"    <tag k={su.quoteattr(k)} v={su.quoteattr(v)} />\n" for k,v in sorted(t.items()))
for nid,(la,lo,t,v) in sorted(mod.items()):
    o.append(f"  <node id='{nid}' version='{v}' action='modify' lat='{la:.7f}' lon='{lo:.7f}'>\n{tx(t)}  </node>")
for i,(la,lo,t) in enumerate(new,1):
    o.append(f"  <node id='-{i}' action='modify' lat='{la:.7f}' lon='{lo:.7f}'>\n{tx(t)}  </node>")
o.append("</osm>")
open('atsk/osm/atsk_josm.osm','w').write('\n'.join(o)+'\n')
import collections
c=collections.Counter(r[0] for r in rep); print(c)
md=["# ATSK – zastávky do OSM (atsk_josm.osm)","",f"Zdroj: `atsk/source/atsk_stops.txt` (299 zastávek). network `{KAZU}` → `{NET}`; u spárovaných zastávek jméno, ref (stop_id) a poloha ze stops.txt.","",
    f"- upravené existující zastávky (poloha, jméno, ref, network): **{c['upraveno']}**",f"- nové zastávky: **{c['nová']}**",
    f"- zastávky KaŽu bez protějšku v stops.txt (jen network): **{c['jen network']}**",
    f"- bus_stop na silnici u nové zastávky → `public_transport=stop_position` (bez highway=bus_stop): **{c['silnice']}**","",
    "## Spárované zastávky","","| stop_id | jméno (ATSK) | OSM node | jméno v OSM | ref v OSM | posun |","|---|---|---|---|---|---|"]
for r in sorted([r for r in rep if r[0]=='upraveno'],key=lambda r:-r[6]):
    md.append(f"| {r[1]} | {r[2]} | [{r[3]}](https://www.openstreetmap.org/node/{r[3]}) | {r[4] or '–'} | {r[5] or '–'} | {r[6]} m |")
md+=["","## Uzly na silnici převedené na stop_position","","| nová zastávka | OSM node | jméno | vzdálenost |","|---|---|---|---|"]
for r in [r for r in rep if r[0]=='silnice']:
    md.append(f"| {r[1]} {r[2]} | [{r[3]}](https://www.openstreetmap.org/node/{r[3]}) | {r[4] or '–'} | {r[6]} m |")
md+=["","## Zastávky KaŽu bez protějšku (změněn jen network)","",", ".join(sorted(f"{r[2]} (`{r[1]}`)" for r in rep if r[0]=='jen network'))]
open('atsk/osm/report.md','w').write('\n'.join(md)+'\n')

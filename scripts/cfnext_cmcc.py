#!/usr/bin/env python3
"""Copy CFNext clash sub, replace server with China Mobile preferred CF IPs. Original CFNext untouched.
env: CFNEXT_SUB (secret URL). out: cfnext-cmcc.yaml"""
import os, sys, re, ipaddress, urllib.request
UA={"User-Agent":"clash.meta"}
def get(u,t=30): return urllib.request.urlopen(urllib.request.Request(u,headers=UA),timeout=t).read().decode()
MAX=int(os.environ.get("MAX_NODES","20"))
sub=get(os.environ["CFNEXT_SUB"])
m=re.search(r"\n  - name: .*?(?=\n  - name: |\n[^ \n]|\Z)", sub, re.S)
if not m: sys.exit("no template node")
tpl=m.group(0)
if "type: vless" not in tpl or "server:" not in tpl: sys.exit("bad template")
cidrs=[ipaddress.ip_network(c) for c in get("https://www.cloudflare.com/ips-v4").split()]
src=["https://github.com/DustinWin/BestCF/releases/download/bestcf/cmcc-ip.txt"]
ips=[]
for u in src:
    try: txt=get(u)
    except Exception as e: print("src fail",u,e); continue
    for line in txt.splitlines():
        h=line.split("#")[0].strip()
        if ":" in h: h=h.split(":")[0]
        try: ip=ipaddress.ip_address(h)
        except ValueError: continue
        if ip.version==4 and any(ip in c for c in cidrs) and str(ip) not in ips: ips.append(str(ip))
ips=ips[:MAX]
if len(ips)<3: sys.exit(f"only {len(ips)} ips, keep old file")
out=["# CFNext 移动优选副本（自动生成，原 CFNext 未改动）","proxies:"]
for i,ip in enumerate(ips,1):
    n=re.sub(r'name: .*', f'name: "CFNext移动优选-{i:02d}"', tpl.strip("\n"), count=1)
    n=re.sub(r'server: .*', f'server: {ip}', n, count=1)
    out.append(n)
open("cfnext-cmcc.yaml","w").write("\n".join(out)+"\n")
print("nodes",len(ips))

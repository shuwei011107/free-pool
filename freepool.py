#!/usr/bin/env python3
"""免费节点池（GitHub Actions 版）。

用法:
  python freepool.py daily     每日：拉源 → 过滤 → 去重 → 测活 → 查出口 → 并入池 → 输出
  python freepool.py hourly    每小时：测池里所有节点，连续 3 次超时剔除，记录最近 48 次 → 输出
  python freepool.py render    只按 state.json 重新生成 output/（不联网）

环境变量:
  MIHOMO   mihomo 可执行文件路径（默认 ./mihomo 或 PATH 里的 mihomo）
  SOURCES_LIMIT  调试用：每个源最多取几个（0=不限）
"""
import base64, hashlib, ipaddress, json, os, random, re, shutil, signal, socket, statistics
import subprocess, sys, tempfile, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(ROOT, 'state.json')
OUT = os.path.join(ROOT, 'output')

# ---------- 可调常量 ----------
SOURCES = [  # (仓库内路径, 最多取几个；0=不限) —— 沿用旧版 freepool.py
    ('ermaozi/get_subscribe/main/subscribe/clash.yml', 0),
    ('chengaopan/AutoMergePublicNodes/master/list.yml', 0),
    ('peasoft/NoMoreWalls/master/list.yml', 0),
    ('Ruk1ng001/freeSub/main/clash.yaml', 0),
    ('go4sharing/sub/main/sub.yaml', 0),
    ('zhangkaiitugithub/passcro/main/speednodes.yaml', 0),
    ('anaer/Sub/main/clash.yaml', 600),
]
RAW = 'https://raw.githubusercontent.com/'
OK_TYPES = {'ss', 'ssr', 'vmess', 'vless', 'trojan', 'hysteria', 'hysteria2', 'tuic', 'anytls', 'wireguard'}
TEST_URL = 'https://www.gstatic.com/generate_204'
TEST_TIMEOUT_MS = 5000
CONCURRENCY = int(os.environ.get('CONCURRENCY', '48'))
KEEP_MAX = 500          # 池总数上限（按延迟）；家宽不受上限挤掉
MIN_ALIVE = 20          # 一次测下来活的少于这个数 → 视为网络问题，不覆盖
FAIL_DROP = 3           # 连续超时几次剔除
HIST_LEN = 48           # 每个节点保留最近多少次每小时检测
STABLE_MIN_HOURS = 48   # 稳定节点：在池中至少多少小时
STABLE_MIN_RATE = 0.95  # 稳定节点：最近 HIST_LEN 次成功率下限
STABLE_MAX_MEDIAN = 800 # 稳定节点：最近 HIST_LEN 次成功延迟中位数上限（ms）
IPINFO_TTL = 7 * 86400  # 出口 IP 信息缓存多久
EXIT_URLS = ['https://api.ipify.org', 'https://www.cloudflare.com/cdn-cgi/trace']  # 通过节点取出口 IP（ipify 只回 IPv4，优先）
# ip-api 的 hosting 标记会漏掉一些机房（如 Datacamp/CDN77）。ISP/AS 名命中这些关键词一律算机房：
DC_WORDS = re.compile(r'datacamp|cdn77|m247|contabo|ovh|hetzner|digitalocean|amazon|aws|google|microsoft|azure|alibaba|aliyun|'
                      r'tencent|oracle|linode|akamai|vultr|choopa|constant|cloudflare|gthost|leaseweb|hostinger|ionos|scaleway|'
                      r'kamatera|bandwagon|it7|dmit|racknerd|colocrossing|psychz|cogent|zenlayer|ucloud|huawei cloud|gcore|g-core|'
                      r'datapacket|hosting|server|vps|cloud|data ?cent|idc|senko|tzulo|global connectivity|brainstorm', re.I)
IPAPI_BATCH = 'http://ip-api.com/batch?fields=status,query,countryCode,country,isp,as,hosting,proxy,mobile&lang=zh-CN'
CTRL_PORT = 19090
LISTEN_BASE = 30000


def log(*a):
    print(time.strftime('%H:%M:%S'), *a, flush=True)


NOPROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(url, data=None, timeout=30, headers=None, opener=NOPROXY, method=None):
    r = urllib.request.Request(url, data=data, method=method, headers={'User-Agent': 'clash.meta', **(headers or {})})
    with opener.open(r, timeout=timeout) as f:
        return f.read(), dict(f.headers)


# ---------- 过滤 / 去重 ----------
def bad_server(s):
    s = str(s or '').strip().lower()
    if not s or s == 'localhost' or s.endswith('.local') or s.endswith('.lan'):
        return True
    try:
        return not ipaddress.ip_address(s).is_global
    except ValueError:
        return False


def key(p):
    return '|'.join([str(p.get('type')), str(p.get('server')).lower(), str(p.get('port')),
                     str(p.get('uuid') or p.get('password') or p.get('auth-str') or p.get('auth') or p.get('private-key') or '')])


def nid(p):
    return hashlib.sha1(key(p).encode()).hexdigest()[:12]


def load_list(b):
    d = yaml.safe_load(b)
    return [p for p in (d or {}).get('proxies') or [] if isinstance(p, dict)] if isinstance(d, dict) else []


# ---------- mihomo ----------
def mihomo_bin():
    for c in [os.environ.get('MIHOMO'), os.path.join(ROOT, 'mihomo'), shutil.which('mihomo')]:
        if c and os.path.exists(c):
            return c
    sys.exit('找不到 mihomo，可设置 MIHOMO=/path/to/mihomo')


class Mihomo:
    """把一批节点（name=节点 id）装进 mihomo，提供测延迟 / 走指定节点发请求。"""

    def __init__(self, proxies, listeners=False):
        self.dir = tempfile.mkdtemp(prefix='mihomo_')
        self.proxies = [dict(p) for p in proxies]
        self.listeners = listeners
        self.bad = []
        self._validate()
        cfg = self._cfg()
        open(os.path.join(self.dir, 'config.yaml'), 'w').write(json.dumps(cfg, ensure_ascii=False))
        self.proc = subprocess.Popen([mihomo_bin(), '-d', self.dir, '-f', os.path.join(self.dir, 'config.yaml')],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(60):
            try:
                http(f'http://127.0.0.1:{CTRL_PORT}/version', timeout=2)
                break
            except Exception:
                time.sleep(0.5)
        else:
            raise RuntimeError('mihomo 没起来')
        self.port = {p['name']: LISTEN_BASE + i for i, p in enumerate(self.proxies)} if listeners else {}

    def _cfg(self):
        c = {'mode': 'global', 'log-level': 'silent', 'ipv6': False, 'allow-lan': False,
             'external-controller': f'127.0.0.1:{CTRL_PORT}', 'geo-auto-update': False,
             'profile': {'store-selected': False}, 'proxies': self.proxies,
             'proxy-groups': [], 'rules': ['MATCH,DIRECT']}
        if self.listeners:
            c['listeners'] = [{'name': 'l' + str(i), 'type': 'mixed', 'listen': '127.0.0.1',
                               'port': LISTEN_BASE + i, 'proxy': p['name']} for i, p in enumerate(self.proxies)]
        return c

    def _validate(self):
        """mihomo 遇到一个解析不了的节点会整份配置失败：用 -t 反复找出坏节点剔掉。"""
        path = os.path.join(self.dir, 'config.yaml')
        for _ in range(500):
            open(path, 'w').write(json.dumps(self._cfg(), ensure_ascii=False))
            r = subprocess.run([mihomo_bin(), '-t', '-d', self.dir, '-f', path], capture_output=True, text=True, timeout=120)
            out = r.stdout + r.stderr
            if r.returncode == 0 and 'test is successful' in out:
                return
            m = re.search(r'proxy (\d+)', out)
            if not m:
                raise RuntimeError('mihomo 配置错误: ' + out[-500:])
            self.bad.append(self.proxies.pop(int(m.group(1))).get('name'))
        raise RuntimeError('坏节点太多')

    def delay(self, name):
        u = (f'http://127.0.0.1:{CTRL_PORT}/proxies/{urllib.parse.quote(name, safe="")}/delay'
             f'?timeout={TEST_TIMEOUT_MS}&url={urllib.parse.quote(TEST_URL, safe="")}')
        try:
            b, _ = http(u, timeout=TEST_TIMEOUT_MS / 1000 + 5)
            return int(json.loads(b).get('delay') or 0)
        except Exception:
            return 0

    def delays(self, names):
        with ThreadPoolExecutor(CONCURRENCY) as ex:
            return dict(zip(names, ex.map(self.delay, names)))

    def exit_ip(self, name):
        port = self.port[name]
        op = urllib.request.build_opener(urllib.request.ProxyHandler(
            {'http': f'http://127.0.0.1:{port}', 'https': f'http://127.0.0.1:{port}'}))
        for u in EXIT_URLS:
            try:
                b, _ = http(u, timeout=10, opener=op)
                t = b.decode(errors='ignore')
                m = re.search(r'^ip=(\S+)', t, re.M) if 'trace' in u else re.match(r'\s*(\S+)', t)
                if m:
                    ip = m.group(1).strip()
                    ipaddress.ip_address(ip)
                    return ip
            except Exception:
                pass
        return None

    def close(self):
        try:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(10)
        except Exception:
            self.proc.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


# ---------- IP 信息（ip-api 批量接口，从 runner 本机查，100 个/次，15 次/分钟） ----------
def ipapi_batch(ips, cache):
    now = int(time.time())
    need = [ip for ip in dict.fromkeys(ips) if ip and (ip not in cache or now - cache[ip].get('t', 0) > IPINFO_TTL)]
    for i in range(0, len(need), 100):
        chunk = need[i:i + 100]
        for attempt in range(3):
            try:
                b, h = http(IPAPI_BATCH, data=json.dumps(chunk).encode(), timeout=30,
                            headers={'Content-Type': 'application/json'})
                for r in json.loads(b):
                    if r.get('status') == 'success':
                        r.pop('status', None)
                        r['t'] = now
                        cache[r.pop('query')] = r
                rl, ttl = int(h.get('X-Rl', 1)), int(h.get('X-Ttl', 0))
                if rl <= 0:
                    time.sleep(ttl + 1)
                break
            except Exception as e:
                log('ip-api 批量失败', repr(e)[:80])
                time.sleep(5 * (attempt + 1))
    return cache


def resolve(host):
    try:
        ipaddress.ip_address(host)
        return host
    except ValueError:
        pass
    try:
        return socket.gethostbyname(host)
    except Exception:
        return None


def classify(node, cache):
    """用出口 IP 判断；拿不到出口就用入口 IP，并标 guess=True。"""
    info, guess = None, False
    if node.get('exit_ip'):
        info = cache.get(node['exit_ip'])
    if not info:
        guess = True
        ip = node.get('entry_ip')
        info = cache.get(ip) if ip else None
    if not info:
        node.update(cc='XX', country='未知', kind='机房', mobile=False, guess=True, isp='')
        return
    home = (not info.get('hosting') and not info.get('proxy')) or bool(info.get('mobile'))
    if home and DC_WORDS.search(f"{info.get('isp', '')} {info.get('as', '')}"):
        home = False
    node.update(cc=(info.get('countryCode') or 'XX').upper(), country=info.get('country') or '未知',
                kind='家宽' if home else '机房', mobile=bool(info.get('mobile')), guess=guess,
                isp=info.get('isp') or '')


def flag(cc):
    if not re.fullmatch(r'[A-Z]{2}', cc or '') or cc == 'XX':
        return '🏳'
    return ''.join(chr(0x1F1E6 + ord(c) - 65) for c in cc)


# ---------- state ----------
def load_state():
    if os.path.exists(STATE):
        return json.load(open(STATE, encoding='utf-8'))
    return {'nodes': {}, 'ipinfo': {}, 'updated': None}


def save_state(st):
    tmp = STATE + '.tmp'
    json.dump(st, open(tmp, 'w', encoding='utf-8'), ensure_ascii=False, separators=(',', ':'))
    os.replace(tmp, STATE)


def stable_info(n, now):
    h = n.get('hist') or []
    if len(h) < HIST_LEN or now - n.get('added', now) < STABLE_MIN_HOURS * 3600:
        return None
    h = h[-HIST_LEN:]
    ok = [d for d in h if d > 0]
    rate = len(ok) / len(h)
    if rate < STABLE_MIN_RATE or not ok:
        return None
    med = statistics.median(ok)
    return (med, rate) if med <= STABLE_MAX_MEDIAN else None


def cap_pool(nodes, now):
    """总数上限 KEEP_MAX：家宽全留；其余稳定优先，再按延迟。"""
    if len(nodes) <= KEEP_MAX:
        return nodes
    home = {k: v for k, v in nodes.items() if v.get('kind') == '家宽'}
    rest = sorted((kv for kv in nodes.items() if kv[1].get('kind') != '家宽'),
                  key=lambda kv: (stable_info(kv[1], now) is None, kv[1].get('delay') or 99999))
    room = max(0, KEEP_MAX - len(home))
    return {**home, **dict(rest[:room])}


# ---------- 输出 ----------
def dump_yaml(path, plist):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        yaml.safe_dump({'proxies': plist}, f, allow_unicode=True, sort_keys=False, width=1000)
    os.replace(tmp, path)


def render(st):
    now = int(time.time())
    nodes = st['nodes']
    for n in nodes.values():   # 规则改了也能即时生效
        classify(n, st.get('ipinfo') or {})
    groups = {}
    for k, n in nodes.items():
        groups.setdefault((n.get('cc', 'XX'), n.get('kind', '机房')), []).append(k)
    named = {}
    for (cc, kind), ks in groups.items():
        ks.sort(key=lambda k: nodes[k].get('delay') or 99999)
        for i, k in enumerate(ks, 1):
            n = nodes[k]
            name = f"{flag(cc)} {n.get('country', '未知')}-{kind}-{i:02d}"
            if n.get('mobile'):
                name += '-移动'
            if n.get('guess'):
                name += '?'
            p = dict(n['proxy'])
            p['name'] = name
            named[k] = p
    order = sorted(nodes, key=lambda k: nodes[k].get('delay') or 99999)
    allp = [named[k] for k in order]
    home = [named[k] for k in order if nodes[k].get('kind') == '家宽']
    dc = [named[k] for k in order if nodes[k].get('kind') != '家宽']
    stable = []
    for k in nodes:
        si = stable_info(nodes[k], now)
        if si:
            stable.append((si[0], k))
    stable.sort()
    stablep = [{**named[k], 'name': '稳定|' + named[k]['name']} for _, k in stable]

    if os.path.isdir(os.path.join(OUT, 'country')):
        shutil.rmtree(os.path.join(OUT, 'country'))
    dump_yaml(os.path.join(OUT, 'all.yaml'), allp)
    dump_yaml(os.path.join(OUT, 'home.yaml'), home)
    dump_yaml(os.path.join(OUT, 'dc.yaml'), dc)
    dump_yaml(os.path.join(OUT, 'stable.yaml'), stablep)
    by_cc = {}
    for k in order:
        by_cc.setdefault(nodes[k].get('cc', 'XX'), []).append(named[k])
    for cc, pl in by_cc.items():
        dump_yaml(os.path.join(OUT, 'country', f'{cc}.yaml'), pl)
    countries = {}
    for k in order:
        n = nodes[k]
        c = countries.setdefault(n.get('cc', 'XX'), {'name': n.get('country', '未知'), 'total': 0, 'home': 0, 'dc': 0})
        c['total'] += 1
        c['home' if n.get('kind') == '家宽' else 'dc'] += 1
    summary = {
        'updated': time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime()),
        'total': len(allp), 'home': len(home), 'dc': len(dc), 'stable': len(stablep),
        'stable_home': sum(1 for _, k in stable if nodes[k].get('kind') == '家宽'),
        'exit_unknown': sum(1 for n in nodes.values() if n.get('guess')),
        'countries': dict(sorted(countries.items(), key=lambda kv: -kv[1]['total'])),
        'last_daily': st.get('last_daily'), 'last_hourly': st.get('last_hourly'),
        'stable_rule': {'min_hours': STABLE_MIN_HOURS, 'checks': HIST_LEN, 'min_rate': STABLE_MIN_RATE,
                        'max_median_ms': STABLE_MAX_MEDIAN},
    }
    json.dump(summary, open(os.path.join(OUT, 'summary.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    log('输出: 全部', len(allp), '家宽', len(home), '机房', len(dc), '稳定', len(stablep), '国家', len(by_cc))
    return summary


# ---------- 每日 ----------
def fetch_sources():
    seen, cands, stats = set(), [], {}
    lim = int(os.environ.get('SOURCES_LIMIT', '0'))
    for path, cap in SOURCES:
        tag = path.split('/')[0]
        s = stats[tag] = {'raw': 0, 'kept': 0}
        try:
            b, _ = http(RAW + path, timeout=60)
            L = load_list(b)
            s['raw'] = len(L)
            if cap and len(L) > cap:
                L = random.sample(L, cap)
            if lim and len(L) > lim:
                L = random.sample(L, lim)
            for p in L:
                if p.get('type') not in OK_TYPES or bad_server(p.get('server')):
                    continue
                k = key(p)
                if k in seen:
                    continue
                seen.add(k)
                cands.append(p)
                s['kept'] += 1
        except Exception as e:
            s['error'] = repr(e)[:100]
    return cands, stats


def daily():
    t0 = time.time()
    st = load_state()
    cands, stats = fetch_sources()
    have = set(st['nodes'])
    new = []
    for p in cands:
        i = nid(p)
        if i in have:
            continue
        q = dict(p)
        q['name'] = i
        new.append(q)
    log('源统计', json.dumps(stats, ensure_ascii=False))
    log('过滤去重后', len(cands), '其中新节点', len(new))
    # 1) 测活
    m = Mihomo(new)
    bad = len(m.bad)
    names = [p['name'] for p in m.proxies]
    res = m.delays(names)
    m.close()
    alive = [p for p in m.proxies if res.get(p['name'])]
    log('mihomo 解析不了', bad, '测活', len(names), '活', len(alive), f'{time.time() - t0:.0f}s')
    # 2) 出口 IP（再开一次 mihomo，每个活节点一个本地端口）
    exits = {}
    if alive:
        m = Mihomo(alive, listeners=True)
        with ThreadPoolExecutor(CONCURRENCY) as ex:
            exits = dict(zip([p['name'] for p in m.proxies], ex.map(m.exit_ip, [p['name'] for p in m.proxies])))
        m.close()
    log('拿到出口 IP', sum(1 for v in exits.values() if v), '/', len(alive), f'{time.time() - t0:.0f}s')
    now = int(time.time())
    by_id = {nid(c): c for c in cands}
    fresh = {}
    for p in alive:
        i = p['name']
        proxy = by_id[i]
        fresh[i] = {'proxy': proxy, 'added': now, 'fails': 0, 'delay': res[i], 'hist': [],
                    'exit_ip': exits.get(i), 'entry_ip': None if exits.get(i) else resolve(str(proxy.get('server')))}
    # 旧池里出口未知的节点，顺手补查一次入口 IP 信息
    ips = [n['exit_ip'] or n['entry_ip'] for n in fresh.values()]
    ips += [n.get('exit_ip') or n.get('entry_ip') for n in st['nodes'].values()]
    ipapi_batch([x for x in ips if x], st['ipinfo'])
    for n in list(fresh.values()) + list(st['nodes'].values()):
        classify(n, st['ipinfo'])
    kinds = {}
    for n in fresh.values():
        kinds[n['kind']] = kinds.get(n['kind'], 0) + 1
    log('新活节点分类', kinds, '出口未知', sum(1 for n in fresh.values() if n['guess']))
    report = {'sources': stats, 'candidates': len(cands), 'new': len(new), 'unparsable': bad,
              'alive_new': len(alive), 'exit_ok': sum(1 for v in exits.values() if v), 'new_kinds': kinds}
    if len(alive) < MIN_ALIVE:
        report['result'] = f'新活节点 {len(alive)} < {MIN_ALIVE}，视为网络问题，本次不并入不覆盖'
    else:
        st['nodes'] = cap_pool({**st['nodes'], **fresh}, now)
        st['last_daily'] = time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())
        prune_ipinfo(st)
        save_state(st)
        s = render(st)
        report.update(result='已更新', total=s['total'], home=s['home'], dc=s['dc'], stable=s['stable'],
                      countries={k: v['total'] for k, v in s['countries'].items()})
    report['seconds'] = int(time.time() - t0)
    log(json.dumps(report, ensure_ascii=False))
    return report


def prune_ipinfo(st):
    used = {n.get('exit_ip') for n in st['nodes'].values()} | {n.get('entry_ip') for n in st['nodes'].values()}
    st['ipinfo'] = {k: v for k, v in st['ipinfo'].items() if k in used}


# ---------- 每小时 ----------
def hourly():
    t0 = time.time()
    st = load_state()
    nodes = st['nodes']
    if not nodes:
        log('池是空的，跳过')
        return {'result': 'empty'}
    proxies = [{**n['proxy'], 'name': k} for k, n in nodes.items()]
    m = Mihomo(proxies)
    for k in m.bad:   # 新版 mihomo 不再支持的节点，直接剔除
        nodes.pop(k, None)
    res = m.delays([p['name'] for p in m.proxies])
    m.close()
    alive = sum(1 for v in res.values() if v)
    report = {'tested': len(res), 'alive': alive, 'unparsable': len(m.bad)}
    need = MIN_ALIVE if len(res) >= 2 * MIN_ALIVE else 1   # 池子很小时只在全灭时才当作网络问题
    if alive < need:
        report['result'] = f'活节点 {alive} < {MIN_ALIVE}，视为网络问题，不记录不覆盖'
        log(json.dumps(report, ensure_ascii=False))
        return report
    dropped = 0
    for k, d in res.items():
        n = nodes[k]
        n['hist'] = (n.get('hist') or [])[-(HIST_LEN - 1):] + [d]
        if d:
            n['fails'], n['delay'] = 0, d
        else:
            n['fails'] = n.get('fails', 0) + 1
            if n['fails'] >= FAIL_DROP:
                nodes.pop(k)
                dropped += 1
    report['dropped'] = dropped
    st['nodes'] = cap_pool(nodes, int(time.time()))
    st['last_hourly'] = time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())
    prune_ipinfo(st)
    save_state(st)
    s = render(st)
    report.update(total=s['total'], home=s['home'], dc=s['dc'], stable=s['stable'], seconds=int(time.time() - t0),
                  result='已更新')
    log(json.dumps(report, ensure_ascii=False))
    return report


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else 'hourly'
    if cmd == 'daily':
        daily()
    elif cmd == 'hourly':
        hourly()
    elif cmd == 'render':
        render(load_state())
    else:
        sys.exit(__doc__)

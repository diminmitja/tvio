"""Builds playlistru.m3u: free channels from iptv-org,
keeps the best working stream per channel, and builds a compact epg.xml.gz
(only our channels, about 3 days) from iptvx.one + epg.pw."""
import concurrent.futures as cf, datetime, gzip, json, re, socket, ssl, tempfile, time
import urllib.error, urllib.parse, urllib.request, xml.etree.ElementTree as ET

PLAYLISTS = [      ("https://iptv-org.github.io/iptv/countries/ru.m3u", "Россия"),("https://iptv-org.github.io/iptv/countries/by.m3u", "Беларусь")]
OVERRIDES = {  # manually verified streams, two key types:
               #   base tvg-id ("ChannelOne.ru")  -> only these urls compete for the channel (priority);
               #                                      best of them wins, first listed wins ties
               #   exact tvg-id ("Russia24.ru@SD") -> that stream's url is swapped in place
    "ChannelOne.ru": [
        "https://streaming.thestream.cyou/live/210-req_offset_28000000-req_window_0_v5.m3u8",
        "http://94.250.255.172/ptv/vitrina/ch.php?id=aHR0cHM6Ly9tZWRpYS5tZWRpYXZpdHJpbmEucnUvYmFsYW5jZXIvdjMvMXR2LzF0dmNoL3N0cmVhbXMuanNvbg",
    ],
    "Russia24.ru": ["https://stream.smotrim.ru/hls2/russia24_hd/playlist_5.m3u8"],
    "Russia1.ru": ["https://live-gtrk.smotrim.ru/vgtrk/bryansk/russia1-hd/index.m3u8"],
    "NTV.ru": [  # official live from ntv.ru; ntv1/2/4/7 are timeshifted (+1..+7) and must not win
        "https://cdn.ntv.ru/ntv0/playlist.m3u8"
    ],
}
IGNORE = [  # channels excluded from the playlist; a channel is skipped if ANY pattern
            # matches (case-insensitive substring) its tvg-id, its name, or its stream host
    "NTK21.ru", "NTVSledstviyeveli.ru", "NovgorOblTV.ru",
    "eurosport1", "eurosport2",
]
EPG_SOURCES = ["https://iptvx.one/EPG", "https://epg.pw/xmltv/epg_RU.xml.gz"]
EPG_MAP = {  # manual tvg-id binding when name matching fails (base tvg-id -> EPG channel id)
    "Belarus4.by": "belarus4-gomel",  # no generic "Беларусь 4" in EPG (it is split by region);
                                      # the selected stream is the Gomel feed
    "STV.by": "stv-by",  # iptv-org lists alt name "СТБ" for STV.by -> matched the Ukrainian СТБ;
                          # latin "STV" also collides, so bind explicitly
}
GROUPS = {  # iptv-org category -> ru (multi-groups "A;B" are translated per part)
    "General": "Общие", "Undefined": "Другое", "Movies": "Кино", "Series": "Сериалы",
    "Music": "Музыка", "Sports": "Спорт", "News": "Новости", "Entertainment": "Развлекательные",
    "Kids": "Детские", "Animation": "Мультфильмы", "Documentary": "Документальные",
    "Lifestyle": "Стиль жизни", "Culture": "Культура", "Religious": "Религиозные",
    "Shop": "Торговые", "Travel": "Путешествия", "Auto": "Авто", "Cooking": "Кулинария",
    "Education": "Образование", "Comedy": "Комедии", "Outdoor": "Активный отдых",
    "Classic": "Классика", "Business": "Бизнес", "Family": "Семейные", "Science": "Наука",
    "Relax": "Релакс", "Legislative": "Государственные",
}
CHANNELS_DB = "https://iptv-org.github.io/api/channels.json"
EPG_URL = "https://raw.githubusercontent.com/diminmitja/tvio/refs/heads/main/epg.xml.gz"
CTX = ssl.create_default_context(); CTX.check_hostname = False; CTX.verify_mode = ssl.CERT_NONE


def get(url, timeout=120):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    data = urllib.request.urlopen(req, timeout=timeout, context=CTX).read()
    return gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data


def tr_group(g):
    return ";".join(GROUPS.get(p.strip(), p.strip()) for p in g.split(";"))


def parse(text, group):
    out, lines, i = [], text.splitlines(), 0
    while i < len(lines):
        if lines[i].startswith("#EXTINF"):
            extra, j = [], i + 1
            while j < len(lines) and lines[j].startswith("#"):
                extra.append(lines[j]); j += 1
            if j < len(lines) and lines[j].strip():
                inf = lines[i]
                if "group-title=" not in inf:  # keep source categories; fall back to the playlist label
                    inf = inf.replace("#EXTINF:-1", f'#EXTINF:-1 group-title="{group}"', 1)
                else:
                    inf = re.sub(r'group-title="([^"]*)"',
                                 lambda m: f'group-title="{tr_group(m.group(1))}"', inf, count=1)
                out.append([inf, extra, lines[j].strip()])
            i = j + 1
        else:
            i += 1
    return out


def hdrs_of(ch):
    hdrs = {"User-Agent": "Mozilla/5.0"}
    for e in ch[1]:
        if e.startswith("#EXTVLCOPT:http-user-agent="): hdrs["User-Agent"] = e.split("=", 1)[1]
        if e.startswith("#EXTVLCOPT:http-referrer="): hdrs["Referer"] = e.split("=", 1)[1]
    return hdrs


def fetch(url, hdrs, limit=256 << 10, secs=10):
    """Reads up to limit bytes / secs; returns (data, final url after redirects, elapsed s). Empty data = failed."""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=hdrs), timeout=15, context=CTX) as r:
            t0, data = time.monotonic(), b""
            while len(data) < limit and time.monotonic() - t0 < secs:
                b = r.read(64 << 10)
                if not b: break
                data += b
            return data, r.geturl(), time.monotonic() - t0
    except Exception:
        return b"", url, 0


def speed(url, hdrs):
    """kbps of the first 256KB; 0 if unreachable."""
    data, _, dt = fetch(url, hdrs)
    return len(data) * 8 / max(dt, 0.01) / 1000 if data else 0


def hls(url, txt, hdrs):
    """Effective kbps of an HLS stream: min(top variant's advertised bandwidth, measured speed of its first segment).
    `url` is the final (post-redirect) playlist url, so relative uris resolve correctly."""
    txt = txt.decode("utf-8", "replace")
    top = None
    for attrs, uri in re.findall(r"#EXT-X-STREAM-INF:([^\n]*)\n(\S+)", txt):
        if uri.startswith("#"): continue
        bw = next((int(kv.split("=", 1)[1]) for kv in attrs.split(",") if kv.startswith("BANDWIDTH=")), 0)
        if bw and (top is None or bw > top[0]): top = (bw, uri)
    if top:
        v, vurl, _ = fetch(urllib.parse.urljoin(url, top[1]), hdrs, 64 << 10)
        seg = re.search(r"^(?!#)\S+", v.decode("utf-8", "replace"), re.M)
        sp = speed(urllib.parse.urljoin(vurl, seg.group(0)), hdrs) if seg else 0
        return min(top[0] / 1000, sp) if sp else 1
    seg = re.search(r"^(?!#)\S+", txt, re.M)          # media playlist: measure its first segment
    return (speed(urllib.parse.urljoin(url, seg.group(0)), hdrs) or 1) if seg else 1


def media(head):
    """Sniff: does the payload look like an actual media stream (not an error/captcha page)?"""
    return (head[:1] == b"\x47" or head[4:8] == b"ftyp" or head[:2] in (b"\xff\xf1", b"\xff\xf9")
            or head[:4] in (b"\x1aE\xdf\xa3", b"\x00\x00\x01\xba") or head[:3] == b"ID3")


def probe(ch):
    """0 = clearly dead (404/410/DNS/refused); else effective kbps of the stream.
    Timeouts and geo-blocks score 1: they stay, but any measurable stream beats them."""
    url = ch[2]; hdrs = hdrs_of(ch)
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=hdrs), timeout=15, context=CTX)
    except urllib.error.HTTPError as e:
        return 0 if e.code in (404, 410) else 1
    except urllib.error.URLError as e:
        return 0 if isinstance(e.reason, (socket.gaierror, ConnectionRefusedError)) else 1
    except Exception:
        return 1
    try:
        with r:
            t0 = time.monotonic()
            head = r.read(8 << 10)
            if head.lstrip().startswith(b"#EXTM3U"):
                return hls(r.geturl(), head + r.read(64 << 10), hdrs)
            if not media(head): return 1
            n = len(head)
            while n < 256 << 10 and time.monotonic() - t0 < 10:
                b = r.read(64 << 10)
                if not b: break
                n += len(b)
            return max(n * 8 / max(time.monotonic() - t0, 0.01) / 1000, 1) if n else 1
    except Exception:
        return 1


def norm(s):
    s = re.sub(r"\(.*?\)|\[.*?\]", "", s.lower())
    for w in (" hd", " fhd", " uhd", " 4k", "телеканал ", "tv channel"):
        s = s.replace(w, "")
    return re.sub(r"[^a-zа-яёіїєґ0-9+]", "", s.replace("плюс", "+").replace("plus", "+"))


CYR = re.compile(r"[а-яёіїєґ]", re.I)


def pick(cands, orig):
    """Best official channel name: localized EPG display-names / iptv-org alt names
    beat the playlist's raw title (with quality tags like '(1080p)')."""
    c = list(dict.fromkeys([orig.strip()] + [n.strip() for n in cands if n and n.strip()]))
    bad = lambda s: bool(re.search(r"\b(hd|fhd|uhd|sd|4k)\b", s, re.I) or re.search(r"[\[\]()]", s))
    c = [n for n in c if not any(n != o and n in o and not bad(o) for o in c)]
    def sc(s):
        v = -len(s) * 0.5
        if CYR.search(s): v += 40
        if bad(s): v -= 15
        if re.search(r"\b(hd|fhd|uhd|sd|4k)\b", s, re.I): v -= 10
        if re.search(r"24/7|not", s, re.I): v -= 10
        return v
    return max(c, key=sc) if c else orig


def split_inf(line):
    """(prefix ending with a comma, display name): the name starts at the first comma
    OUTSIDE quotes, so names containing commas ('Channel (Украина, Германия)') stay intact."""
    q = False
    for i, c in enumerate(line):
        if c == '"': q = not q
        elif c == "," and not q:
            return line[:i + 1], line[i + 1:]
    return line, ""


def epg_load(url):
    """Streams an XMLTV source; returns (name->id index, {id: channel xml}, {id: [programme xml]}, {id: [display-name]})."""
    now = datetime.datetime.now(datetime.timezone.utc)
    lo, hi = (now - datetime.timedelta(days=1)).strftime("%Y%m%d"), (now + datetime.timedelta(days=3)).strftime("%Y%m%d")
    try:
        tmp = tempfile.TemporaryFile()
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=600, context=CTX) as r:
            while chunk := r.read(1 << 20):
                tmp.write(chunk)
        tmp.seek(0); magic = tmp.read(2); tmp.seek(0)
        fh = gzip.GzipFile(fileobj=tmp) if magic == b"\x1f\x8b" else tmp
        idx, chans, progs, disp = {}, {}, {}, {}
        for _, el in ET.iterparse(fh, events=("end",)):
            if el.tag == "channel":
                cid = el.get("id"); chans[cid] = ET.tostring(el, encoding="unicode").strip()
                for dn in el.findall("display-name"):
                    if dn.text:
                        idx.setdefault(norm(dn.text), cid); disp.setdefault(cid, []).append(dn.text)
                el.clear()
            elif el.tag == "programme":
                s, e = (el.get("start") or "")[:8], (el.get("stop") or "")[:8]
                if e >= lo and s <= hi:
                    progs.setdefault(el.get("channel"), []).append(ET.tostring(el, encoding="unicode").strip())
                el.clear()
        return {k: v for k, v in idx.items() if v in progs}, chans, progs, disp
    except Exception as e:
        print("EPG failed", url, e)
        return {}, {}, {}, {}


chans = []
for url, group in PLAYLISTS:
    chans += parse(get(url).decode("utf-8"), group)
TIMESHIFT = re.compile(r"@(Plus|Minus)\d+$", re.I)  # "+1..+9" streams air the wrong clock time vs the EPG


def ignored(ch, tid):
    """Skip channels matching the IGNORE list: substring of tvg-id, name, or stream host."""
    host = urllib.parse.urlparse(ch[2]).netloc.lower()
    hay = f"{tid} {ch[0]} {host}".lower()
    return any(p.lower() in hay for p in IGNORE)


groups, order = {}, []
for ch in chans:  # one group per channel (tvg-id base); its streams compete
    m = re.search(r'tvg-id="([^"]*)"', ch[0])
    tid = m.group(1) if m else ""
    if ignored(ch, tid): continue  # blocked by the IGNORE list
    if TIMESHIFT.search(tid): continue  # skip timeshifted variants (e.g. Russia1.ru@Plus2)
    if tid in OVERRIDES:  # exact tvg-id: swap this stream's url in place
        u = OVERRIDES[tid]
        ch[2] = u[0] if isinstance(u, (list, tuple)) else u
    b = tid.split("@")[0] or ch[2]
    if b not in groups: groups[b] = []; order.append(b)
    groups[b].append(ch)
ovr_pool = {}  # base -> set of override urls (those streams get selection priority)
for b, us in OVERRIDES.items():  # base keys: verified streams join the pool (first listed = wins ties)
    if "@" in b: continue        # exact-id keys are handled above
    us = us if isinstance(us, (list, tuple)) else [us]
    inf = groups[b][0][0] if b in groups else f'#EXTINF:-1 group-title="{PLAYLISTS[0][1]}"'
    if b not in groups: order.append(b)
    for u in reversed(us):
        groups.setdefault(b, []).insert(0, [inf, [], u])
    ovr_pool[b] = set(us)  # channels with overrides: only these compete (priority)
cands = [c for b in order for c in groups[b]]
with cf.ThreadPoolExecutor(48) as ex:
    scores = list(ex.map(probe, cands))
best, i = {}, 0
for b in order:
    win, ws = None, -1
    pri = b in ovr_pool  # OVERRIDES have priority: only they compete when present
    for c in groups[b]:
        s = scores[i]; i += 1
        if pri and c[2] not in ovr_pool[b]:
            continue
        if s > ws: win, ws = c, s
    if win is None and pri:  # all overrides dead: fall back to the general pool
        j = i - len(groups[b])
        for k, c in enumerate(groups[b]):
            if scores[j + k] > ws: win, ws = c, scores[j + k]
    if ws > 0: best[b] = win
    if len(groups[b]) > 1:
        print(f"  {b}: {len(groups[b])} streams -> {win[2][:90]} ({'unmeasurable' if ws <= 1 else f'{ws:.0f} kbps'})"
              f"{' [OVERRIDES]' if pri else ''}")
chans = [best[b] for b in order if b in best]
dead = [b for b in order if b not in best]
if dead: print(f"dead channels ({len(dead)}): {', '.join(dead)}")

db = {c["id"]: [c["name"]] + c.get("alt_names", []) for c in json.loads(get(CHANNELS_DB))}
sources = [epg_load(u) for u in EPG_SOURCES]
used, bound = {}, 0
for ch in chans:
    m = re.search(r'tvg-id="([^"]*)"', ch[0])
    base = (m.group(1) if m else "").split("@")[0]
    head, title = split_inf(ch[0])
    names = [title] + db.get(base, [])
    names.sort(key=lambda n: not CYR.search(n))  # cyrillic names first: latin "NTV" would hit DE's n-tv
    hit, dns = None, []
    if base in EPG_MAP and EPG_MAP[base] in sources[0][1]:  # manual binding first
        cid = EPG_MAP[base]
        hit, dns, used[f"s0.{cid}"] = f"s0.{cid}", sources[0][3].get(cid, []), (0, cid)
    for si, (idx, _, _, dsp) in enumerate(sources):
        if hit: break
        cid = next((idx[norm(n)] for n in names if norm(n) in idx), None)
        if cid:
            hit = f"s{si}.{cid}"; used[hit] = (si, cid); dns = dsp.get(cid, []); break
    head = re.sub(r' ?tvg-id="[^"]*"', "", head)
    if hit:
        head = head.replace("#EXTINF:-1", f'#EXTINF:-1 tvg-id="{hit}"', 1); bound += 1
    alts = db.get(base, [])
    if hit:  # drop alt names that norm-map to a DIFFERENT epg channel (bad source data,
        own = hit.split(".", 1)[1]  # e.g. iptv-org lists "СТБ" as an alt of STV.by)
        alts = [n for n in alts if not any(ix.get(norm(n)) not in (None, own) for ix, _, _, _ in sources)]
    ch[0] = head + pick(dns + alts, title)

with gzip.open("epg.xml.gz", "wt", encoding="utf-8") as g:
    g.write('<?xml version="1.0" encoding="UTF-8"?>\n<tv generator-info-name="iptv-ua-ru">\n')
    for new_id, (si, cid) in used.items():
        g.write(sources[si][1][cid].replace(f'id="{cid}"', f'id="{new_id}"', 1) + "\n")
    for new_id, (si, cid) in used.items():
        for p in sources[si][2].get(cid, []):
            g.write(p.replace(f'channel="{cid}"', f'channel="{new_id}"', 1) + "\n")
    g.write("</tv>\n")

with open("playlistru.m3u", "w", encoding="utf-8") as f:
    f.write(f'#EXTM3U url-tvg="{EPG_URL}" x-tvg-url="{EPG_URL}"\n')
    for inf, extra, url in chans:
        f.write(inf + "\n" + "".join(e + "\n" for e in extra) + url + "\n")
print(f"channels: {len(chans)}/{len(order)} (probed {len(cands)} streams, dead channels: {len(order) - len(chans)}), with EPG: {bound}")

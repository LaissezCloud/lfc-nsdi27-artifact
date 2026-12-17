#!/usr/bin/env python3
"""Small, dependency-free forensic ticker sidecar.

The ledger is append-only JSON-in-SQLite: the payload is retained verbatim so
new event fields can be added without a migration.  The HTTP API deliberately
speaks in domain terms (runs, tree, series, attribution) rather than exposing
the storage layout to the UI.
"""
import json, os, sqlite3, threading, uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, parse_qs, quote, unquote, urlencode
from urllib.request import Request, urlopen

ROOT = os.path.dirname(__file__)
DB_PATH = os.environ.get("LC_LEDGER_PATH", os.path.join(ROOT, "run-ledger.sqlite3"))
RUN_ID = os.environ.get("LC_RUN_ID", "unassigned")
lock = threading.Lock()

def now(): return datetime.now(timezone.utc).isoformat()

def db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    c = sqlite3.connect(DB_PATH, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("""CREATE TABLE IF NOT EXISTS runs (
      run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, ended_at TEXT,
      manifest TEXT NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS events (
      seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE NOT NULL,
      run_id TEXT NOT NULL, ts TEXT NOT NULL, kind TEXT NOT NULL,
      application TEXT, source TEXT, trace_id TEXT, span_id TEXT,
      payload TEXT NOT NULL)""")
    c.execute("CREATE INDEX IF NOT EXISTS events_run_ts ON events(run_id,ts)")
    c.execute("CREATE INDEX IF NOT EXISTS events_run_kind ON events(run_id,kind)")
    c.execute("""CREATE TABLE IF NOT EXISTS connections (
      connection_id TEXT PRIMARY KEY, name TEXT NOT NULL,
      kind TEXT NOT NULL CHECK(kind IN ('local','remote_api','sqlite')),
      run_id TEXT NOT NULL, endpoint TEXT, ledger_path TEXT,
      prometheus_url TEXT, jaeger_url TEXT, created_at TEXT NOT NULL)""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_connections_kind_run ON connections(kind,run_id)")
    c.execute("PRAGMA optimize")
    c.commit(); return c

CONN = db()

def ensure_run(manifest=None):
    if manifest is None:
        manifest = {"run_id": RUN_ID, "started_at": now()}
        try:
            with open(os.path.join(os.path.dirname(DB_PATH), "run-manifest.json")) as f: manifest = json.load(f)
        except (OSError, ValueError): pass
    rid = manifest.get("run_id", RUN_ID)
    with lock:
        CONN.execute("INSERT OR IGNORE INTO runs(run_id,started_at,manifest) VALUES(?,?,?)",
                     (rid, manifest.get("started_at", now()), json.dumps(manifest, sort_keys=True)))
        CONN.execute("""INSERT OR IGNORE INTO connections
          (connection_id,name,kind,run_id,created_at) VALUES(?,?,?,?,?)""",
          ("local:"+rid, manifest.get("name") or rid, "local", rid, now()))
        CONN.commit()
    return rid

ensure_run()

def event(row):
    row = dict(row); row.setdefault("event_id", str(uuid.uuid4())); row.setdefault("run_id", RUN_ID)
    row.setdefault("ts", now()); row.setdefault("schema_version", 1)
    ensure_run({"run_id": row["run_id"], "started_at": row["ts"]})
    kind = row.get("kind", row.get("type", "event")); payload = json.dumps(row, sort_keys=True)
    with lock:
        CONN.execute("INSERT OR IGNORE INTO events(event_id,run_id,ts,kind,application,source,trace_id,span_id,payload) VALUES(?,?,?,?,?,?,?, ?,?)",
                     (row["event_id"], row["run_id"], row["ts"], kind, row.get("application"), row.get("source"), row.get("trace_id"), row.get("span_id"), payload))
        CONN.commit()
    return row

def events(rid, start=None, end=None, kind=None):
    q = "SELECT payload FROM events WHERE run_id=?"; args=[rid]
    if start: q += " AND ts>=?"; args.append(start)
    if end: q += " AND ts<=?"; args.append(end)
    if kind: q += " AND kind=?"; args.append(kind)
    q += " ORDER BY ts,seq"
    return [json.loads(x[0]) for x in CONN.execute(q,args)]

def resource_from_event(event):
    """Return the most specific hardware identity recorded on an event.

    Trades carry a concrete node in ``node`` while the matching order retains
    the family instrument (for example H100).  Price decisions can use a
    NodeDesc instead.  Prefer the concrete identity so the tree and ticker
    never collapse a machine quote into its family aggregate.
    """
    node = event.get("node")
    if isinstance(node, str) and node:
        return node
    if isinstance(node, dict) and node.get("NodeType"):
        return str(node["NodeType"])
    return event.get("instrument") or event.get("symbol")

def visible_market_sample(event):
    """Extract a caller-visible market quote, never an application's bid.

    In FCFS an Anywhere request for H100/A100 reads the type-level book, whose
    price is the first node in that scheduler-visible type bucket.  An exact
    node request reads that node's own book.  A price decision's ``price`` is
    instead an application's willingness to pay, so it must stay in the
    attribution chain and must not become a ticker quote.
    """
    if event.get("kind") == "price_decision":
        inputs = event.get("market_inputs") or {}
        ask = inputs.get("BestAskPrice", inputs.get("best_ask"))
        bid = inputs.get("BestBidPrice", inputs.get("best_bid"))
        if isinstance(ask, (int, float)) and ask > 0:
            return {"event_id":event.get("event_id"), "ts":event.get("ts"), "price":ask, "side":"ASK", "source":"visible market ask"}
        if isinstance(bid, (int, float)) and bid > 0:
            return {"event_id":event.get("event_id"), "ts":event.get("ts"), "price":bid, "side":"BID", "source":"visible market bid"}
        return None
    if event.get("kind") in ("book_snapshot", "book_change", "trade") and isinstance(event.get("price"), (int, float)):
        side=event.get("side")
        return {"event_id":event.get("event_id"), "ts":event.get("ts"), "price":event["price"], "side":(str(side).upper() if side else side), "source":"market event"}
    return None

def visible_market_series(source_events, instrument=None):
    out=[]
    for event in source_events:
        if not instrument or resource_from_event(event) == instrument:
            sample=visible_market_sample(event)
            if sample: out.append(sample)
    if instrument and not out:
        # A roll-up has no independently authored quote. Show the scheduler's
        # visible best side from its concrete child books when available.
        grouped={}
        for event in source_events:
            resource=resource_from_event(event) or ""
            sample=visible_market_sample(event)
            if resource.startswith(instrument+"_") and sample:
                grouped.setdefault((sample["ts"], sample["side"]),[]).append(sample)
        out=[]
        for key, samples in grouped.items():
            side=key[1]
            winner=(min(samples,key=lambda x:x["price"]) if side=="ASK" else
                    max(samples,key=lambda x:x["price"]) if side=="BID" else samples[0])
            out.append({"event_id":winner.get("event_id"),"ts":key[0],"side":side,
                        "price":(winner["price"] if side in ("ASK","BID") else
                                 sum(x["price"] for x in samples)/len(samples)),
                        "source":("best ask(child visible quotes)" if side=="ASK" else
                                  "best bid(child visible quotes)" if side=="BID" else
                                  "mean(child visible quotes)")})
    return out

def policy_series(source_events, instrument=None):
    """Return autoscaler willingness-to-pay, kept separate from market quotes."""
    out=[]
    for event in source_events:
        if event.get("kind") != "price_decision" or not instrument or resource_from_event(event) != instrument:
            continue
        price=event.get("price")
        if isinstance(price, (int, float)):
            out.append({"event_id":event.get("event_id"),"ts":event.get("ts"),"price":price,
                        "side":"BUY", "source":"autoscaler policy bid", "series":"policy",
                        "application":event.get("application")})
    return out

def tree_from_events(source_events):
    """Build hardware-first hierarchy from instrument/topology event fields."""
    root={"id":"cluster","label":"Cluster","kind":"cluster","children":{},"prices":[]}
    for e in source_events:
        instrument=resource_from_event(e)
        if not instrument: continue
        parts=[p for p in str(instrument).split("|") if p]
        if len(parts)==1 and "_" in parts[0]: parts=[parts[0].split("_",1)[0],parts[0]]
        topo=e.get("topology")
        if topo is None and isinstance(e.get("node",{}),dict): topo=e.get("node",{}).get("meta")
        if isinstance(topo,dict):
            for key in ("scale_out","scale_up","socket","numa"):
                if key in topo: parts.append(f"{key}={topo[key]}")
        node=root
        for i,p in enumerate(parts):
            node["children"].setdefault(p,{"id":"/".join(parts[:i+1]),"label":p,"kind":"resource","children":{},"prices":[]})
            node=node["children"][p]
        sample=visible_market_sample(e)
        if sample: node["prices"].append(sample)
    def finish(n):
        kids=list(n.pop("children",{}).values())
        for k in kids: finish(k)
        n["children"]=kids
        vals=[x["price"] for x in n.get("prices",[]) if isinstance(x.get("price"),(int,float))]
        child_vals=[k["latest_price"] for k in kids if isinstance(k.get("latest_price"),(int,float))]
        if vals:
            # A concrete or type-level book quote takes precedence over any
            # synthetic roll-up.  This matches FCFS's pricing visibility.
            n["aggregation"]=n["prices"][-1].get("source")
            n["latest_price"]=vals[-1]
            n["child_contribution_count"]=0
        else:
            child_sides=[k.get("latest_side") for k in kids if k.get("latest_side")]
            if child_vals and child_sides and all(side == "ASK" for side in child_sides):
                n["aggregation"]="best ask(child visible quotes)"
                n["latest_price"]=min(child_vals)
            elif child_vals and child_sides and all(side == "BID" for side in child_sides):
                n["aggregation"]="best bid(child visible quotes)"
                n["latest_price"]=max(child_vals)
            else:
                n["aggregation"]="mean(child visible quotes)" if child_vals else None
                n["latest_price"]=(sum(child_vals)/len(child_vals) if child_vals else None)
            n["child_contribution_count"]=len(child_vals)
        n["latest_side"] = n["prices"][-1].get("side") if n.get("prices") else (child_sides[0] if child_vals and child_sides and all(side == child_sides[0] for side in child_sides) else None)
    finish(root); return root

def tree(rid): return tree_from_events(events(rid))

def connection_dict(row, status="connected", error=None):
    keys=("connection_id","name","kind","run_id","endpoint","ledger_path","prometheus_url","jaeger_url","created_at")
    out=dict(zip(keys,row)); out["status"]=status
    if error: out["error"]=error
    return out

def get_connection(cid):
    row=CONN.execute("""SELECT connection_id,name,kind,run_id,endpoint,ledger_path,
      prometheus_url,jaeger_url,created_at FROM connections WHERE connection_id=?""",(cid,)).fetchone()
    return connection_dict(row) if row else None

def list_connections():
    with lock:
        for rid,manifest_json in CONN.execute("SELECT run_id,manifest FROM runs").fetchall():
            manifest=json.loads(manifest_json)
            CONN.execute("""INSERT OR IGNORE INTO connections
              (connection_id,name,kind,run_id,created_at) VALUES(?,?,?,?,?)""",
              ("local:"+rid,manifest.get("name") or rid,"local",rid,manifest.get("started_at") or now()))
        CONN.commit()
        rows=CONN.execute("""SELECT connection_id,name,kind,run_id,endpoint,ledger_path,
          prometheus_url,jaeger_url,created_at FROM connections ORDER BY created_at DESC""").fetchall()
    return [connection_dict(r) for r in rows]

def allowed_ledger_path(raw):
    target=Path(raw).expanduser().resolve()
    defaults=[str(Path(DB_PATH).resolve().parent), "/var/output", "/run-archives"]
    roots=[Path(p).expanduser().resolve() for p in os.environ.get("LC_RUN_ROOTS",os.pathsep.join(defaults)).split(os.pathsep) if p]
    if not any(target==root or root in target.parents for root in roots):
        raise ValueError("ledger path is outside LC_RUN_ROOTS")
    if not target.is_file(): raise ValueError("ledger file does not exist")
    return target

def open_readonly_ledger(path):
    return sqlite3.connect("file:"+quote(str(path))+"?mode=ro", uri=True)

def fetch_json(url, timeout=4):
    req=Request(url,headers={"Accept":"application/json"})
    with urlopen(req,timeout=timeout) as response: return json.loads(response.read())

def register_connection(payload):
    kind=payload.get("kind")
    if kind=="remote_api":
        endpoint=str(payload.get("endpoint","")).rstrip("/")
        if urlparse(endpoint).scheme not in ("http","https"): raise ValueError("endpoint must be http:// or https://")
        remote_runs=fetch_json(endpoint+"/api/v1/runs")
        if not remote_runs: raise ValueError("remote dashboard has no runs")
        run_id=payload.get("run_id") or remote_runs[0]["run_id"]
        if not any(x.get("run_id")==run_id for x in remote_runs): raise ValueError("run_id not found on remote dashboard")
        ledger_path=None
    elif kind=="sqlite":
        path=allowed_ledger_path(payload.get("ledger_path", ""))
        with open_readonly_ledger(path) as ext:
            rows=ext.execute("SELECT run_id,manifest FROM runs ORDER BY started_at DESC").fetchall()
        if not rows: raise ValueError("ledger contains no runs")
        run_id=payload.get("run_id") or rows[0][0]
        if run_id not in {x[0] for x in rows}: raise ValueError("run_id not found in ledger")
        endpoint=None; ledger_path=str(path)
    else: raise ValueError("kind must be remote_api or sqlite")
    cid=str(uuid.uuid4())
    values=(cid,payload.get("name") or run_id,kind,run_id,endpoint,ledger_path,payload.get("prometheus_url"),payload.get("jaeger_url"),now())
    with lock:
        CONN.execute("INSERT INTO connections VALUES(?,?,?,?,?,?,?,?,?)",values); CONN.commit()
    return get_connection(cid)

def connection_events(conn, start=None, end=None, kind=None):
    if conn["kind"]=="local": return events(conn["run_id"],start,end,kind)
    if conn["kind"]=="sqlite":
        q="SELECT payload FROM events WHERE run_id=?"; args=[conn["run_id"]]
        if start: q+=" AND ts>=?"; args.append(start)
        if end: q+=" AND ts<=?"; args.append(end)
        if kind: q+=" AND kind=?"; args.append(kind)
        q+=" ORDER BY ts,seq"
        with open_readonly_ledger(conn["ledger_path"]) as ext: return [json.loads(x[0]) for x in ext.execute(q,args)]
    params={k:v for k,v in (("start",start),("end",end),("kind",kind)) if v}
    suffix=("?"+urlencode(params)) if params else ""
    return fetch_json(conn["endpoint"]+"/api/v1/runs/"+quote(conn["run_id"],safe="")+"/events"+suffix)

def series_from_events(source_events, instrument=None):
    market=visible_market_series(source_events, instrument)
    for sample in market: sample.setdefault("series", "market")
    return sorted(market + policy_series(source_events, instrument), key=lambda x: x.get("ts") or "")

def attribution_from_events(source_events, target=None):
    decisions=[x for x in source_events if x.get("kind")=="price_decision"]
    if target: decisions=[x for x in decisions if x.get("event_id")==target or x.get("decision_id")==target]
    chains=[]
    for d in decisions:
        did=d.get("decision_id") or d.get("event_id")
        order_ids={x.get("order_id") for x in source_events if x.get("decision_id")==did}
        chains.append({"decision":d,"linked_events":[x for x in source_events if x.get("decision_id")==did or x.get("event_id")==did or x.get("order_id") in order_ids]})
    return chains

class Handler(BaseHTTPRequestHandler):
    def send_json(self, value, status=200):
        data=json.dumps(value).encode(); self.send_response(status); self.send_header("Content-Type","application/json"); self.send_header("Content-Length",str(len(data))); self.end_headers(); self.wfile.write(data)
    def body(self): return json.loads(self.rfile.read(int(self.headers.get("Content-Length",0)) or 0) or b"{}")
    def do_POST(self):
        path=urlparse(self.path).path
        if path=="/api/v1/connections":
            try: self.send_json(register_connection(self.body()),201)
            except (ValueError,HTTPError,URLError,sqlite3.Error) as exc: self.send_json({"error":str(exc)},400)
            return
        if path=="/api/v1/runs":
            m=self.body(); rid=ensure_run(m); self.send_json({"run_id":rid,"manifest":m},201); return
        if path.endswith("/events"):
            row=self.body()
            parts=path.strip("/").split("/")
            if len(parts)>=4 and parts[0:3]==["api","v1","runs"]: row.setdefault("run_id", parts[3])
            self.send_json(event(row),202); return
        if path.endswith("/panels"):
            row=self.body(); row["run_id"]=path.strip("/").split("/")[3]; row["kind"]="metric_catalog"; self.send_json(event(row),202); return
        self.send_json({"error":"not found"},404)
    def do_GET(self):
        p=urlparse(self.path); bits=p.path.strip("/").split("/"); q=parse_qs(p.query)
        if p.path=="/healthz": self.send_json({"ok":True,"run_id":RUN_ID,"connections":len(list_connections())}); return
        if p.path=="/api/v1/connections": self.send_json(list_connections()); return
        if len(bits)>=4 and bits[0:3]==["api","v1","connections"]:
            cid=unquote(bits[3]); conn=get_connection(cid)
            if not conn: self.send_json({"error":"connection not found"},404); return
            if len(bits)==4: self.send_json(conn); return
            view=bits[4]
            try:
                source=connection_events(conn,q.get("start",[None])[0],q.get("end",[None])[0],q.get("kind",[None])[0] if view=="events" else None)
                if view=="events": self.send_json(source); return
                if view=="tree": self.send_json(tree_from_events(source)); return
                if view=="series": self.send_json(series_from_events(source,q.get("instrument",[None])[0])); return
                if view=="attribution": self.send_json(attribution_from_events(source,q.get("event_id",[None])[0])); return
                if view=="panels": self.send_json([x for x in source if x.get("kind")=="metric_catalog"]); return
                self.send_json({"error":"view not found"},404)
            except (HTTPError,URLError,ValueError,sqlite3.Error) as exc: self.send_json({"error":str(exc)},502)
            return
        if p.path=="/api/v1/runs":
            self.send_json([{"run_id":r,"started_at":s,"ended_at":e,"manifest":json.loads(m)} for r,s,e,m in CONN.execute("SELECT run_id,started_at,ended_at,manifest FROM runs ORDER BY started_at DESC")]); return
        if len(bits)>=4 and bits[0:3]==["api","v1","runs"]:
            rid=bits[3]
            if len(bits)==5 and bits[4]=="tree": self.send_json(tree(rid)); return
            if len(bits)==5 and bits[4]=="events": self.send_json(events(rid,q.get("start",[None])[0],q.get("end",[None])[0],q.get("kind",[None])[0])); return
            if len(bits)==5 and bits[4]=="attribution":
                self.send_json(attribution_from_events(events(rid),q.get("event_id",[None])[0])); return
            if len(bits)==5 and bits[4]=="panels":
                self.send_json(events(rid, kind="metric_catalog")); return
            if len(bits)==5 and bits[4]=="series":
                self.send_json(series_from_events(events(rid,q.get("start",[None])[0],q.get("end",[None])[0]),q.get("instrument",[None])[0])); return
        # static UI
        path="/index.html" if p.path in ("/","") else p.path
        try:
            with open(os.path.join(ROOT,"static",path.lstrip("/")),"rb") as f: data=f.read()
            self.send_response(200); self.send_header("Content-Type","text/html" if path.endswith("html") else "application/javascript"); self.send_header("Content-Length",str(len(data))); self.end_headers(); self.wfile.write(data)
        except OSError: self.send_json({"error":"not found"},404)
    def log_message(self,*args): pass
    def do_DELETE(self):
        bits=urlparse(self.path).path.strip("/").split("/")
        if len(bits)==4 and bits[0:3]==["api","v1","connections"]:
            cid=unquote(bits[3]); conn=get_connection(cid)
            if not conn: self.send_json({"error":"connection not found"},404); return
            if conn["kind"]=="local": self.send_json({"error":"local runs cannot be detached"},409); return
            with lock: CONN.execute("DELETE FROM connections WHERE connection_id=?",(cid,)); CONN.commit()
            self.send_json({"detached":cid}); return
        self.send_json({"error":"not found"},404)

if __name__=="__main__":
    port=int(os.environ.get("PORT","8088")); ThreadingHTTPServer(("0.0.0.0",port),Handler).serve_forever()

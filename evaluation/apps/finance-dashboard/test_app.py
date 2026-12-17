import importlib, json, os, sqlite3, tempfile, unittest
from unittest.mock import patch

class DashboardModelTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        os.environ["LC_LEDGER_PATH"] = os.path.join(self.tmp.name, "run.sqlite3")
        os.environ["LC_RUN_ID"] = "test-run"
        os.environ["LC_RUN_ROOTS"] = self.tmp.name
        import app
        try: app.CONN.close()
        except Exception: pass
        self.app = importlib.reload(app)

    def tearDown(self):
        self.app.CONN.close(); self.tmp.cleanup()

    def test_append_only_events_and_derived_parent(self):
        self.app.event({"kind":"book_snapshot", "instrument":"H100_0", "side":"bid", "price":4.0})
        self.app.event({"kind":"book_snapshot", "instrument":"H100_1", "side":"bid", "price":6.0})
        tree = self.app.tree("test-run")
        self.assertEqual(tree["latest_price"], 6.0)
        self.assertEqual(tree["aggregation"], "best bid(child visible quotes)")
        self.assertEqual(len(self.app.events("test-run", kind="book_snapshot")), 2)

    def test_concrete_node_decision_is_not_collapsed_into_family(self):
        self.app.event({"kind":"price_decision", "node":{"NodeType":"H100_0001"}, "price":8.5, "market_inputs":{"BestAskPrice":2.0}})
        self.app.event({"kind":"price_decision", "node":{"NodeType":"A100_0001"}, "price":5.0, "market_inputs":{"BestAskPrice":1.5}})
        tree = self.app.tree("test-run")
        h100 = next(x for x in tree["children"] if x["label"] == "H100")
        machine = next(x for x in h100["children"] if x["label"] == "H100_0001")
        self.assertEqual(machine["latest_price"], 2.0)
        self.assertEqual(self.app.series_from_events(self.app.events("test-run"), "H100_0001")[0]["price"], 2.0)

    def test_type_visible_quote_beats_machine_rollup(self):
        self.app.event({"kind":"price_decision", "node":{"NodeType":"H100"}, "price":99.0, "market_inputs":{"BestAskPrice":2.0}})
        self.app.event({"kind":"price_decision", "node":{"NodeType":"H100_0001"}, "price":88.0, "market_inputs":{"BestAskPrice":3.0}})
        self.app.event({"kind":"price_decision", "node":{"NodeType":"H100_0002"}, "price":77.0, "market_inputs":{"BestAskPrice":5.0}})
        h100 = next(x for x in self.app.tree("test-run")["children"] if x["label"] == "H100")
        self.assertEqual(h100["latest_price"], 2.0)
        self.assertEqual(h100["aggregation"], "visible market ask")

    def test_lfc_type_quote_uses_best_child_ask(self):
        self.app.event({"kind":"book_snapshot", "instrument":"H100_0001", "price":1.8, "side":"ASK"})
        self.app.event({"kind":"book_snapshot", "instrument":"H100_0002", "price":2.1, "side":"ASK"})
        h100 = next(x for x in self.app.tree("test-run")["children"] if x["label"] == "H100")
        self.assertEqual(h100["latest_price"], 1.8)
        self.assertEqual(h100["aggregation"], "best ask(child visible quotes)")

    def test_market_series_keeps_source_event_id(self):
        row = self.app.event({"kind":"price_decision", "node":{"NodeType":"H100"}, "price":9.0, "market_inputs":{"BestAskPrice":2.0}})
        series = self.app.series_from_events(self.app.events("test-run"), "H100")
        self.assertEqual(series[-1]["event_id"], row["event_id"])

    def test_policy_series_keeps_application_for_overlay(self):
        self.app.event({"kind":"price_decision", "application":"batch-1", "node":{"NodeType":"H100"}, "price":9.0})
        series = self.app.series_from_events(self.app.events("test-run"), "H100")
        policy = [x for x in series if x.get("series") == "policy"]
        self.assertEqual(policy[0]["application"], "batch-1")

    def test_local_run_appears_as_connection(self):
        connections = self.app.list_connections()
        self.assertEqual(connections[0]["connection_id"], "local:test-run")
        self.assertEqual(connections[0]["kind"], "local")

    def test_completed_sqlite_ledger_can_be_attached_read_only(self):
        path = os.path.join(self.tmp.name, "completed.sqlite3")
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE runs(run_id TEXT PRIMARY KEY,started_at TEXT,ended_at TEXT,manifest TEXT)")
            db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY,event_id TEXT,run_id TEXT,ts TEXT,kind TEXT,application TEXT,source TEXT,trace_id TEXT,span_id TEXT,payload TEXT)")
            db.execute("INSERT INTO runs VALUES(?,?,?,?)",("archive-run","2026-08-30T00:00:00Z",None,json.dumps({"run_id":"archive-run"})))
            payload={"event_id":"e1","run_id":"archive-run","ts":"2026-08-30T00:00:01Z","kind":"trade","instrument":"H100_0","price":7.5}
            db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?)",(1,"e1","archive-run",payload["ts"],"trade",None,"exchange",None,None,json.dumps(payload)))
        conn=self.app.register_connection({"kind":"sqlite","name":"Archived run","ledger_path":path})
        self.assertEqual(conn["run_id"],"archive-run")
        self.assertEqual(self.app.connection_events(conn)[0]["price"],7.5)

    def test_remote_dashboard_connection_selects_requested_run(self):
        remote_runs=[{"run_id":"new-run"},{"run_id":"old-run"}]
        with patch.object(self.app,"fetch_json",return_value=remote_runs):
            conn=self.app.register_connection({"kind":"remote_api","endpoint":"http://cluster.example:8088","run_id":"old-run"})
        self.assertEqual(conn["kind"],"remote_api")
        self.assertEqual(conn["run_id"],"old-run")

if __name__ == "__main__": unittest.main()

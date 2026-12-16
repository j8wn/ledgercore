import { useEffect, useState } from "react";
import type { FormEvent } from "react";
import { createRoot } from "react-dom/client";
import "@fontsource/instrument-serif/latin-400.css";
import "@fontsource/ibm-plex-sans/latin-400.css";
import "@fontsource/ibm-plex-sans/latin-500.css";
import "@fontsource/ibm-plex-sans/latin-600.css";
import "./styles.css";

type Cell = string | number | boolean | null;
type Row = Record<string, Cell>;
type Overview = { services: { service: string; status: string }[]; kafka: {
  status: string; observedAt?: string; consumerLag?: Record<string, number>; deadLetterRetained?: number;
} };
const tabs = ["Overview", "Transactions", "Ledger", "Fraud", "Reconciliation"] as const;
type Tab = typeof tabs[number];

async function request<T>(token: string, path: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch("/api/v1" + path, {
    ...init, headers: { ...init.headers, Authorization: "Bearer " + token }
  });
  if (!response.ok) {
    const problem = await response.json().catch(() => ({}));
    throw new Error((problem.code || "HTTP " + response.status).replaceAll("_", " "));
  }
  return (response.status === 204 ? undefined : await response.json()) as T;
}

function localTime(value: Cell) {
  const date = new Date(String(value));
  return Number.isNaN(date.valueOf()) ? "—" : date.toLocaleString();
}

function Badge({ value }: { value: Cell }) {
  const label = String(value ?? "UNKNOWN");
  const severity = ["UP", "COMPLETED", "POSTED", "APPROVE", "REVERSED"].includes(label) ? "good"
    : ["FAILED", "REJECTED", "REJECT", "UNAVAILABLE"].includes(label) ? "bad" : "wait";
  return <span className={"badge " + severity}>{label.replaceAll("_", " ")}</span>;
}

function Table({ columns, rows, render }: { columns: [string, string][]; rows: Row[];
  render?: (key: string, row: Row) => React.ReactNode }) {
  if (rows.length === 0) return <p className="empty">No records in this view.</p>;
  return <div className="scroll"><table><thead><tr>{columns.map(([key,label]) => <th key={key}>{label}</th>)}</tr></thead>
    <tbody>{rows.map((row, index) => <tr key={String(row.event_id ?? row.transaction_id ?? row.id) + ":" + index}>
      {columns.map(([key]) => <td key={key}>{render ? render(key,row) : row[key] ?? "—"}</td>)}
    </tr>)}</tbody></table></div>;
}

function OperationsOverview({ overview, pending, performance }: {
  overview?: Overview;
  pending?: number;
  performance: Record<string, number>;
}) {
  const services = overview?.services ?? [];
  const ready = services.filter(service => service.status === "UP").length;
  const lag = overview?.kafka.consumerLag;
  const totalLag = lag && Object.values(lag).reduce((total, value) => total + value, 0);
  const metrics = [
    { label: "Pending transfers", value: pending?.toLocaleString() },
    { label: "Completed per second", value: performance.completedPerSecond?.toFixed(2) },
    { label: "P99 completion (ms)", value: performance.p99Millis?.toFixed(1) },
    { label: "Ledger posting success", value: performance.successPercent === undefined
      ? undefined : performance.successPercent.toFixed(1) + "%" },
  ];

  return <div className="operations-sheet">
    <section aria-labelledby="processing-heading">
      <div className="sheet-heading">
        <h2 id="processing-heading">Transfer processing</h2>
        <a className="report-link" href="http://localhost:3000/d/ledgercore/ledgercore-operations">Open Grafana</a>
      </div>
      <dl className="metric-band">
        {metrics.map(({ label, value }) => <div key={label}>
          <dt>{label}</dt>
          <dd>{value ?? "—"}</dd>
        </div>)}
      </dl>
    </section>
    <div className="operations-detail">
      <section aria-labelledby="readiness-heading">
        <div className="section-head">
          <h2 id="readiness-heading">Service readiness</h2>
          {services.length > 0 && <small>{ready} of {services.length} ready</small>}
        </div>
        <Table columns={[["service","Service"],["status","Status"]]} rows={services}
          render={(key,row) => key === "status" ? <Badge value={row[key]} /> : row[key]} />
      </section>
      <section aria-labelledby="kafka-heading">
        <div className="section-head">
          <h2 id="kafka-heading">Kafka consumer groups</h2>
          <Badge value={overview?.kafka.status ?? "UNKNOWN"} />
        </div>
        <Table columns={[["group","Group"],["lag","Offset lag"]]} rows={Object.entries(lag ?? {})
          .map(([group,value]) => ({group,lag:value.toLocaleString()}))} />
        <dl className="kafka-totals">
          <div><dt>Total lag</dt><dd>{totalLag?.toLocaleString() ?? "—"}</dd></div>
          <div><dt>Retained dead letters</dt><dd>{overview?.kafka.deadLetterRetained?.toLocaleString() ?? "—"}</dd></div>
        </dl>
      </section>
    </div>
  </div>;
}

function App() {
  const [token, setToken] = useState("");
  const [input, setInput] = useState("");
  const [tab, setTab] = useState<Tab>("Overview");
  const [overview, setOverview] = useState<Overview>();
  const [pending, setPending] = useState<number>();
  const [performance, setPerformance] = useState<Record<string, number>>({});
  const [report, setReport] = useState<Row>();
  const [rows, setRows] = useState<Row[]>([]);
  const [events, setEvents] = useState<Row[]>([]);
  const [selected, setSelected] = useState("");
  const [state, setState] = useState("");
  const [offset, setOffset] = useState(0);
  const [refresh, setRefresh] = useState(0);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [settled, setSettled] = useState(false);
  const [notice, setNotice] = useState("");
  const [accountId, setAccountId] = useState("");
  const [account, setAccount] = useState<Row>();

  useEffect(() => {
    if (!token) return;
    let ignore = false;
    setBusy(true);
    setError("");
    const load = async () => {
      try {
        if (tab === "Overview") {
          const [system, backlog, metrics] = await Promise.all([
            request<Overview>(token,"/operations/overview"), request<{pending:number}>(token,"/transactions/pending"),
            request<Record<string,number>>(token,"/operations/performance").catch(() => ({}))
          ]);
          if (!ignore) { setOverview(system); setPending(backlog.pending); setPerformance(metrics); }
        } else if (tab === "Reconciliation") {
          const result = await request<Row>(token,"/reconciliation/reports");
          if (!ignore) setReport(result);
        } else {
          const path = tab === "Transactions" ? "/transactions" : tab === "Ledger" ? "/ledger/journals" : "/fraud/alerts";
          const result = await request<Row[]>(token, path + "?limit=25&offset=" + offset +
            (tab === "Transactions" && state ? "&state=" + state : ""));
          if (!ignore) setRows(result);
        }
      } catch (failure) {
        if (!ignore) setError((failure as Error).message);
      } finally {
        if (!ignore) { setBusy(false); setSettled(true); }
      }
    };
    void load();
    const timer = tab === "Overview" ? window.setInterval(() => void load(), 15000) : undefined;
    return () => { ignore = true; window.clearInterval(timer); };
  }, [tab, token, refresh, offset, state]);

  useEffect(() => {
    let ignore = false;
    setEvents([]);
    if (selected && token) {
      request<Row[]>(token,"/audit/transactions/" + selected)
        .then(result => { if (!ignore) setEvents(result); })
        .catch(failure => { if (!ignore) setError((failure as Error).message); });
    }
    return () => { ignore = true; };
  }, [token, selected, refresh]);

  function connect(event: FormEvent) {
    event.preventDefault();
    setToken(input.trim());
    setInput("");
  }

  async function review(id: string, decision: string) {
    setNotice("");
    try {
      await request(token,"/fraud/reviews/" + id + "/decision", {
        method:"POST", body:JSON.stringify({ decision }),
        headers: {"Content-Type":"application/json","Idempotency-Key":"review-" + id + "-" + decision}
      });
      setNotice("Review recorded.");
      setRefresh(refresh + 1);
    } catch (failure) { setError((failure as Error).message); }
  }

  async function findAccount(event: FormEvent) {
    event.preventDefault();
    setAccount(undefined);
    setError("");
    try {
      setAccount(await request<Row>(token,"/accounts/" + encodeURIComponent(accountId.trim())));
    } catch (failure) { setError((failure as Error).message); }
  }

  if (!token) return <main className="access">
    <div className="access-header">
      <span>Operations console</span>
      <span>Synthetic funds</span>
    </div>
    <div className="access-body">
      <h1 className="access-title">LedgerCore</h1>
      <form className="connect" onSubmit={connect}>
        <h2>Connect to the local stack</h2>
        <label htmlFor="token">Bearer token</label>
        <input id="token" type="password" value={input} autoComplete="off" autoCapitalize="none"
          spellCheck={false} aria-describedby="token-help" onChange={event => setInput(event.target.value)} required />
        <p id="token-help">Generate an operations or administrator token with <code>scripts/local.py token</code>.</p>
        <button className="primary" disabled={!input.trim()}>Connect</button>
      </form>
    </div>
  </main>;

  return <div className="shell">
    <header className="masthead">
      <div className="brand-line">
        <span className="wordmark">LedgerCore</span>
        <span className="environment">Synthetic funds</span>
      </div>
      <nav aria-label="Operations" className="primary-nav">{tabs.map(item => <button className={tab === item ? "active" : ""}
        aria-current={tab === item ? "page" : undefined} key={item} onClick={() => {
          if (tab === item) return;
          setTab(item); setOffset(0); setRows([]); setSelected(""); setNotice(""); setError(""); setSettled(false);
        }}>{item}</button>)}</nav>
    </header>
    <main className="workspace">
      <div className="page-header"><h1>{tab}</h1><div className="tools">
        <button className="refresh" onClick={() => setRefresh(refresh + 1)} disabled={busy}>{busy ? "Refreshing…" : "Refresh"}</button>
        <button onClick={() => { setToken(""); setRows([]); setSelected(""); setAccount(undefined); setOverview(undefined);
          setReport(undefined); setPending(undefined); setPerformance({}); setError(""); setNotice(""); setSettled(false); }}>Disconnect</button>
      </div></div>
      <>
        {error && <p className="alert" role="alert">{error}</p>}
        {notice && <p className="notice" role="status">{notice}</p>}
        {tab === "Overview" && <OperationsOverview overview={overview} pending={pending} performance={performance} />}
        {tab === "Transactions" && <section className="panel">
          <div className="section-head"><h2>Transaction explorer</h2>
            <label>Status <select value={state} onChange={event => { setState(event.target.value); setOffset(0); }}>
              {["","RISK_PENDING","REVIEW_REQUIRED","PROCESSING","COMPLETED","REJECTED","FAILED","REVERSED"].map(option =>
                <option key={option} value={option}>{option.replaceAll("_"," ") || "All"}</option>)}</select></label>
          </div>
          {settled && <Table columns={[["id","Transaction ID"],["request_body","Movement"],["state","Status"],["created_at","Submitted"]]}
            rows={rows} render={(key,row) => {
              if (key === "state") return <Badge value={row[key]} />;
              if (key === "created_at") return localTime(row[key]);
              if (key === "id") return <button className="text-button mono" onClick={() => setSelected(String(row.id))}>{row.id}</button>;
              try { const movement = JSON.parse(String(row.request_body));
                return <><strong>{new Intl.NumberFormat(undefined,{style:"currency",currency:movement.currency})
                  .format(movement.amountMinor / 100)}</strong><small className="mono">{movement.from ?? "Cash"} → {movement.to ?? "Cash"}</small></>;
              } catch { return "—"; }
            }} />}
          {selected && <div className="subsection"><h3>Lifecycle <small className="mono">{selected}</small></h3>
            <Table columns={[["state","State"],["emitted_at","Time"]]} rows={events}
              render={(key,row) => key === "state" ? <Badge value={row[key]} /> : localTime(row[key])} /></div>}
        </section>}
        {tab === "Ledger" && <>
          <section className="panel"><div className="section-head"><h2>Posted journals</h2></div>
            {settled && <Table columns={[["id","Journal"],["kind","Type"],["account_id","Account"],
              ["side","Side"],["amount","Minor units"],["reversal_of","Reverses"]]} rows={rows} />}
          </section>
          <section className="panel"><h2>Account lookup</h2><form className="inline" onSubmit={findAccount}>
            <label htmlFor="account">Account ID</label><input id="account" value={accountId} required
              onChange={event => setAccountId(event.target.value)} /><button>Look up</button></form>
            {account && <Table columns={[["id","Account"],["owner_id","Owner"],["classification","Class"],
              ["currency","Currency"],["balance_minor","Balance in minor units"]]} rows={[account]} />}
          </section>
        </>}
        {tab === "Fraud" && <section className="panel"><div className="section-head"><h2>Flagged transactions</h2></div>
          {settled && <Table columns={[["transaction_id","Transaction"],["risk_score","Risk score"],["reasons","Rules"],
            ["decision","Disposition"],["actions","Review"]]} rows={rows} render={(key,row) => {
              if (key === "decision") return <Badge value={row[key]} />;
              if (key === "actions") return row.decision === "REVIEW" ? <div className="tools">
                {["APPROVE","REJECT"].map(decision => <button key={decision} onClick={() => void review(String(row.transaction_id),decision)}>
                  {decision === "APPROVE" ? "Approve" : "Reject"}</button>)}</div> : "—";
              return row[key] ?? "—";
            }} />}
        </section>}
        {tab === "Reconciliation" && <section className="panel"><div className="section-head"><h2>Balance reconstruction</h2>
          {report && <Badge value={report.discrepancies === 0 ? "UP" : "FAILED"} />}</div>
          {report && <Table columns={[["accounts_checked","Accounts checked"],["discrepancies","Discrepancies"],
            ["customer_minor","Customer funds (cents)"],["cash_minor","Cash (cents)"],["observedAt","Observed"]]}
            rows={[report]} render={(key,row) => key === "observedAt" ? localTime(row[key]) : row[key]} />}
        </section>}
        {["Transactions","Ledger","Fraud"].includes(tab) && settled && <footer className="tools">
          <button disabled={offset === 0 || busy} onClick={() => setOffset(Math.max(0,offset-25))}>Previous</button>
          <button disabled={(tab === "Ledger" ? new Set(rows.map(row => row.id)).size : rows.length) < 25 || busy}
            onClick={() => setOffset(offset+25)}>Next</button>
        </footer>}
      </>
    </main>
  </div>;
}

createRoot(document.getElementById("root")!).render(<App />);

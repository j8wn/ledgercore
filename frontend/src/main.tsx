import { Fragment, useEffect, useState } from "react";
import type { FormEvent } from "react";
import { createRoot } from "react-dom/client";
import "@fontsource/instrument-serif/latin-400.css";
import "@fontsource/ibm-plex-sans/latin-400.css";
import "@fontsource/ibm-plex-sans/latin-500.css";
import "@fontsource/ibm-plex-sans/latin-600.css";
import "./styles.css";

type Cell = string | number | boolean | null;
type Row = Record<string, Cell>;
type Movement = { from?: string | null; to?: string | null; amountMinor: number; currency: string };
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

function movementFrom(row?: Row): Movement | undefined {
  if (typeof row?.request_body !== "string") return;
  try {
    const movement = JSON.parse(row.request_body) as Movement | null;
    if (movement && Number.isFinite(movement.amountMinor) && /^[A-Z]{3}$/.test(movement.currency)) return movement;
  } catch {
    return;
  }
}

function Reference({ value }: { value: string }) {
  return <span title={value}>
    <span className="sr-only">{value}</span>
    <span aria-hidden="true" className="id-full">{value}</span>
    <span aria-hidden="true" className="id-short">{value.length <= 15 ? value : value.slice(0, 8) + "…" + value.slice(-4)}</span>
  </span>;
}

function Badge({ value }: { value: Cell }) {
  const label = String(value ?? "UNKNOWN");
  const severity = ["UP", "COMPLETED", "POSTED", "APPROVE", "REVERSED"].includes(label) ? "good"
    : ["FAILED", "REJECTED", "REJECT", "UNAVAILABLE"].includes(label) ? "bad" : "wait";
  return <span className={"badge " + severity}>{label.replaceAll("_", " ")}</span>;
}

function Table({ columns, rows, render, detail, stack = false }: { columns: [string, string][]; rows: Row[];
  render?: (key: string, row: Row) => React.ReactNode; detail?: (row: Row) => React.ReactNode; stack?: boolean }) {
  if (rows.length === 0) return <p className="empty">No records in this view.</p>;
  return <div className={stack ? "table-stack" : "scroll"}><table role="table">
    <thead role="rowgroup"><tr role="row">{columns.map(([key,label]) =>
      <th key={key} role="columnheader" scope="col">{label}</th>)}</tr></thead>
    <tbody role="rowgroup">{rows.map((row, index) => {
      const expanded = detail?.(row);
      return <Fragment key={String(row.event_id ?? row.transaction_id ?? row.id) + ":" + index}>
        <tr role="row">
      {columns.map(([key, label]) => <td key={key} role="cell">
        {stack && <span className="cell-label" aria-hidden="true">{label}</span>}
        <div className={["id","transaction_id","account_id","reversal_of"].includes(key) ? "cell-value identifier" : "cell-value"}>
          {render ? render(key,row) : row[key] ?? "—"}
        </div>
      </td>)}
        </tr>
        {expanded && <tr role="row" className="record-detail"><td role="cell" colSpan={columns.length}>{expanded}</td></tr>}
      </Fragment>;
    })}</tbody></table></div>;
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

function formatUsdMinor(value?: Cell) {
  const integer = String(value ?? "");
  if (!/^-?\d+$/.test(integer) || (typeof value === "number" && !Number.isSafeInteger(value))) return "—";
  const cents = BigInt(integer);
  const absolute = cents < 0n ? -cents : cents;
  return (cents < 0n ? "−$" : "$") + (absolute / 100n).toLocaleString("en-US")
    + "." + String(absolute % 100n).padStart(2, "0");
}

function ReconciliationReport({ report }: { report: Row }) {
  const counts = [
    { label: "Accounts checked", value: report.accounts_checked },
    { label: "Mismatched balances", value: report.mismatched_balances },
    { label: "Invalid journals", value: report.invalid_journals },
  ];
  const balances = [
    { label: "Customer liabilities", value: report.customer_minor },
    { label: "Cash ledger", value: report.cash_minor },
  ];

  return <section className="reconciliation-sheet" aria-labelledby="reconstruction-heading">
    <div className="sheet-heading">
      <h2 id="reconstruction-heading">Balance reconstruction</h2>
      {typeof report.observedAt === "string" && <small>Observed <time dateTime={report.observedAt}>
        {localTime(report.observedAt)}
      </time></small>}
    </div>
    <dl className="reconciliation-counts">
      <div className={report.discrepancies === 0 ? "result balanced" : "result"}>
        <dt>Discrepancies</dt><dd>{report.discrepancies ?? "—"}</dd>
      </div>
      {counts.map(({ label, value }) => <div key={label}><dt>{label}</dt><dd>{value ?? "—"}</dd></div>)}
    </dl>
    <dl className="reconciliation-balances">
      {balances.map(({ label, value }) => <div key={label}><dt>{label}</dt><dd>{formatUsdMinor(value)}</dd></div>)}
    </dl>
  </section>;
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
  const [history, setHistory] = useState<{ id: string; events: Row[] } | { id: string; error: string }>();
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
    setHistory(undefined);
    if (selected && token) {
      request<Row[]>(token,"/audit/transactions/" + encodeURIComponent(selected))
        .then(events => { if (!ignore) setHistory({ id: selected, events }); })
        .catch(failure => { if (!ignore) setHistory({ id: selected, error: (failure as Error).message }); });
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

  const selectedHistory = history?.id === selected ? history : undefined;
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
            <label className="filter">Status <select value={state} onChange={event => {
              setState(event.target.value); setOffset(0); setSelected("");
            }}>
              {["","RISK_PENDING","REVIEW_REQUIRED","PROCESSING","COMPLETED","REJECTED","FAILED","REVERSED"].map(option =>
                <option key={option} value={option}>{option.replaceAll("_"," ") || "All"}</option>)}</select></label>
          </div>
          {settled && <Table columns={[["id","Transaction ID"],["request_body","Movement"],["state","Status"],["created_at","Submitted"]]}
            rows={rows} stack render={(key,row) => {
              if (key === "state") return <Badge value={row[key]} />;
              if (key === "created_at") return localTime(row[key]);
              if (key === "id") {
                const id = String(row.id);
                return <button className="text-button identifier" aria-label={"Lifecycle for " + id}
                  aria-expanded={selected === id} aria-controls={selected === id ? "transaction-lifecycle" : undefined}
                  onClick={() => setSelected(selected === id ? "" : id)}>
                  <Reference value={id} />
                </button>;
              }
              const movement = movementFrom(row);
              if (movement) {
                return <><strong>{new Intl.NumberFormat(undefined,{style:"currency",currency:movement.currency})
                  .format(movement.amountMinor / 100)}</strong><small className="movement-path">
                    <Reference value={movement.from ?? "Cash"} /><span aria-hidden="true">→</span>
                    <span className="sr-only">to</span><Reference value={movement.to ?? "Cash"} />
                  </small></>;
              }
              return "—";
            }} detail={row => {
              if (row.id !== selected) return;
              const movement = movementFrom(row);
              return <section className="subsection" id="transaction-lifecycle" aria-labelledby="lifecycle-heading">
                <h3 id="lifecycle-heading">Lifecycle</h3><small className="identifier">{selected}</small>
                {movement && <dl className="movement-accounts">
                  <div><dt>From</dt><dd className="identifier">{movement.from ?? "Cash"}</dd></div>
                  <div><dt>To</dt><dd className="identifier">{movement.to ?? "Cash"}</dd></div>
                </dl>}
                {!selectedHistory && <p className="empty" role="status">Loading lifecycle…</p>}
                {selectedHistory && ("error" in selectedHistory
                  ? <p className="alert" role="alert">{selectedHistory.error}</p>
                  : selectedHistory.events.length > 0
                    ? <ol className="lifecycle">{selectedHistory.events.map(event => <li key={String(event.event_id)}>
                      <Badge value={event.state} />
                      <time dateTime={String(event.emitted_at)}>{localTime(event.emitted_at)}</time>
                    </li>)}</ol>
                    : <p className="empty">No lifecycle events recorded.</p>)}
              </section>;
            }} />}
        </section>}
        {tab === "Ledger" && <>
          <section className="panel"><div className="section-head"><h2>Posted journals</h2></div>
            {settled && <Table columns={[["id","Journal"],["kind","Type"],["account_id","Account"],
              ["side","Side"],["amount","Minor units"],["reversal_of","Reverses"]]} rows={rows} stack />}
          </section>
          <section className="panel"><h2>Account lookup</h2><form className="inline" onSubmit={findAccount}>
            <label htmlFor="account">Account ID</label><input id="account" value={accountId} required
              onChange={event => setAccountId(event.target.value)} /><button>Look up</button></form>
            {account && <Table columns={[["id","Account"],["owner_id","Owner"],["classification","Class"],
              ["currency","Currency"],["balance_minor","Balance in minor units"]]} rows={[account]} stack />}
          </section>
        </>}
        {tab === "Fraud" && <section className="panel"><div className="section-head"><h2>Flagged transactions</h2></div>
          {settled && <Table columns={[["transaction_id","Transaction"],["risk_score","Risk score"],["reasons","Rules"],
            ["decision","Disposition"],["actions","Review"]]} rows={rows} stack render={(key,row) => {
              if (key === "decision") return <Badge value={row[key]} />;
              if (key === "actions") return row.decision === "REVIEW" ? <div className="tools">
                {["APPROVE","REJECT"].map(decision => <button key={decision} onClick={() => void review(String(row.transaction_id),decision)}>
                  {decision === "APPROVE" ? "Approve" : "Reject"}</button>)}</div> : "—";
              return row[key] ?? "—";
            }} />}
        </section>}
        {tab === "Reconciliation" && report && <ReconciliationReport report={report} />}
        {["Transactions","Ledger","Fraud"].includes(tab) && settled && <footer className="tools">
          <button disabled={offset === 0 || busy} onClick={() => { setOffset(offset-25); setSelected(""); }}>Previous</button>
          <button disabled={(tab === "Ledger" ? new Set(rows.map(row => row.id)).size : rows.length) < 25 || busy}
            onClick={() => { setOffset(offset+25); setSelected(""); }}>Next</button>
        </footer>}
      </>
    </main>
  </div>;
}

createRoot(document.getElementById("root")!).render(<App />);

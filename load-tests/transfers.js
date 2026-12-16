import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";

const accounts = (__ENV.ACCOUNTS || "").split(",").filter(Boolean);
const rate = Number(__ENV.RATE || "100");
const seconds = Number(__ENV.SECONDS || "30");
const mode = __ENV.MODE || "steady";
const base = __ENV.BASE_URL || "http://gateway:8080";
const offered = new Counter("submissions_offered");
const accepted = new Counter("submissions_accepted");
const ambiguous = new Counter("submissions_ambiguous");
const duplicated = new Counter("duplicate_submissions");
const seed = __ENV.RUN_ID;
const ramped = mode === "ramp" || mode === "spike";

export const options = {
  discardResponseBodies: true,
  scenarios: {
    transfers: ramped ? {
      executor: "ramping-arrival-rate",
      startRate: Math.max(1, Math.floor(rate/10)), timeUnit: "1s",
      stages: [{ target: rate, duration: (mode === "spike" ? 1 : seconds) + "s" },
        { target: rate, duration: seconds + "s" }, { target: 0, duration: "1s" }],
      preAllocatedVUs: Number(__ENV.PRE_VUS || "50"), maxVUs: Number(__ENV.MAX_VUS || "500")
    } : {
      executor: "constant-arrival-rate",
      rate, timeUnit: "1s", duration: seconds + "s", preAllocatedVUs: Number(__ENV.PRE_VUS || "50"),
      maxVUs: Number(__ENV.MAX_VUS || "500")
    }
  }
};

export function setup() {
  if (!seed || !__ENV.TOKEN || accounts.length < 2) throw new Error("RUN_ID, TOKEN and two ACCOUNTS are required");
}

export default function () {
  const sequence = exec.scenario.iterationInTest;
  const left = mode === "contention" ? 0 : sequence % accounts.length;
  const right = (left + 1 + Math.floor(sequence/accounts.length) % (accounts.length - 1)) % accounts.length;
  const body = JSON.stringify({
    from: accounts[left], to: accounts[right], amountMinor: 1 + (sequence % 997),
    location: "US", currency: "USD", kind: "TRANSFER"
  });
  const params = { headers: { "Authorization": "Bearer " + __ENV.TOKEN, "Content-Type": "application/json",
    "Idempotency-Key": seed + "-" + sequence }, timeout: "5s", tags: { name: "submit_transfer" } };
  function submit() {
    offered.add(1);
    const reply = http.post(base + "/api/v1/transactions", body, params);
    if (reply.status === 202) accepted.add(1);
    if (reply.status === 0 || reply.status === 502 || reply.status === 503 || reply.status === 504) ambiguous.add(1);
  }
  submit();
  if (mode === "duplicate" && sequence % 5 === 0) { duplicated.add(1); submit(); }
}

export function handleSummary(data) {
  return { stdout: JSON.stringify(data) + "\n" };
}

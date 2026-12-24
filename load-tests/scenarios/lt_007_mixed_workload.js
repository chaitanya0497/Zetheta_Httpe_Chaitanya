// loadtests/lt_007_mixed_workload.js
import http from "k6/http";
import { check } from "k6";
import { BASE_URL, authHeaders, pickAccountPair, submitP2PPayment, txnLatency } from "./httpe_common.js";

export const options = {
  scenarios: {
    mixed_traffic: {
      executor: "ramping-arrival-rate",
      startRate: 0,
      timeUnit: "1s",
      preAllocatedVUs: 1500,
      maxVUs: 6000,
      stages: [
        { duration: "10m", target: 12000 }, 
        { duration: "60m", target: 12000 }, 
        { duration: "5m",  target: 0 },   
      ],
    },
  },
  thresholds: {
    "http_req_failed{scenario:LT-007}": ["rate<0.001"],
    "httpe_txn_duration_ms{endpoint:POST /payments}": ["p(99)<100"],
    "httpe_txn_duration_ms{endpoint:GET /ledger}": ["p(99)<35"],
    "httpe_txn_duration_ms{endpoint:POST /compensate}": ["p(99)<150"],
  },
};

export default function () {
  const bucket = (__VU * 37 + __ITER) % 100; 
  const id = `${__ENV.RUN_ID}-${__VU}-${__ITER}`;
  const corrId = `corr-lt007-${id}`;

  if (bucket < 60) {
    submitP2PPayment("LT-007", `p2p-${id}`, corrId);
  } else if (bucket < 80) {
    
    const { senderId } = pickAccountPair(__VU, __ITER);
    const res = http.get(`${BASE_URL}/v1/accounts/${senderId}/ledger`, {
      headers: authHeaders(`read-${id}`, "none", corrId),
      tags: { scenario: "LT-007", endpoint: "GET /ledger" },
    });
    txnLatency.add(res.timings.duration, { scenario: "LT-007", endpoint: "GET /ledger" });
    check(res, { "ledger 200": (r) => r.status === 200 });
  } else if (bucket < 90) {
    submitMerchantPayment("LT-007", `merch-${id}`, corrId);
  } else if (bucket < 95) {
    const targetTxnId = pop_recent_completed_txn_id();
    const res = http.post(`${BASE_URL}/v1/payments/${targetTxnId}/compensate`, "{}", {
      headers: authHeaders(`comp-${id}`, "comp", corrId),
      tags: { scenario: "LT-007", endpoint: "POST /compensate" },
    });
    txnLatency.add(res.timings.duration, { scenario: "LT-007", endpoint: "POST /compensate" });
    check(res, { "compensate accepted": (r) => r.status === 200 || r.status === 202 });
  } else {
    
    http.get(`${BASE_URL}/v1/fx/rates?pair=USD-INR`, {
      headers: authHeaders(`fx-${id}`, "none", corrId),
      tags: { scenario: "LT-007", endpoint: "GET /fx" },
    });
  }
}

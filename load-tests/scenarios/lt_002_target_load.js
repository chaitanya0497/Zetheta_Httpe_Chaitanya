// loadtests/lt_002_target_load.js
import { submitP2PPayment, txnLatency } from "./httpe_common.js";

export const options = {
  scenarios: {
    warmup_and_target: {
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
    "http_req_failed{scenario:LT-002}": ["rate<0.001"],               
    "httpe_txn_duration_ms{scenario:LT-002}": [
      "p(50)<40",
      "p(95)<75",
      "p(99)<100",
    ],
  },
};

export default function () {
  const idemKey = `lt002-${__ENV.RUN_ID}-${__VU}-${__ITER}`;
  const corrId = `corr-${idemKey}`;
  submitP2PPayment("LT-002", idemKey, corrId);
}

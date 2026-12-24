// loadtests/lt_006_failover_under_load.js
import { submitP2PPayment } from "./httpe_common.js";

export const options = {
  scenarios: {
    load_stream: {
      executor: "ramping-arrival-rate",
      startRate: 0,
      timeUnit: "1s",
      preAllocatedVUs: 1500,
      maxVUs: 6000,
      stages: [
        { duration: "5m",  target: 12000 }, 
        { duration: "30m", target: 12000 }, 
        { duration: "5m",  target: 0 },     
      ],
    },
    fault_injector: {
      executor: "per-vu-iterations",
      vus: 1,
      iterations: 1,
      startTime: "15m",
      exec: "triggerPrimaryFailover",
    },
  },
  thresholds: {
    "http_req_failed{scenario:LT-006}": ["rate<0.01"], 
    "httpe_txn_duration_ms{scenario:LT-006}": ["p(99)<100"],
  },
};

export function triggerPrimaryFailover() {
  
  trigger_aws_fis_experiment(__ENV.FIS_KILL_PRIMARY_ID);
  record_marker("LT-006_PRIMARY_KILLED");
}

export default function () {
  
  const idemKey = `lt006-${__ENV.RUN_ID}-${__VU}-${__ITER}`;
  const corrId = `corr-${idemKey}`;

  let res = submitP2PPayment("LT-006", idemKey, corrId);
  if (res.status === 503 || res.status === 0) {
    sleep_with_full_jitter(baseMs=25, capMs=150);
    submitP2PPayment("LT-006", idemKey, corrId); 
  }
}

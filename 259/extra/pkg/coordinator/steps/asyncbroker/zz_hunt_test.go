package asyncbroker

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func TestHuntEnqueueStoredResult(t *testing.T) {
	step, rdb := newAsyncTestStep(t, nil)
	b, _ := json.Marshal(api.ResultMessage{ID: "team-a:job1", StatusCode: 200, Payload: `{"done":true}`})
	if err := rdb.LPush(t.Context(), resultKey("team-a", "job1"), b).Err(); err != nil { t.Fatal(err) }
	for _, mode := range []string{"wait", "enqueue"} {
		reqCtx, rec := asyncReqCtx(t, `{"model":"test-model"}`, map[string]string{defaultModeHeader: mode, defaultTenantHeader: "team-a", "X-Request-Id": "job1"})
		reqCtx.RequestID = "job1"
		err := step.Execute(log.IntoContext(t.Context(), log.Log), reqCtx)
		t.Logf("%s: err=%v code=%d body=%s", mode, err, rec.Code, rec.Body.String())
	}
}

func TestHuntBadTimeout(t *testing.T) {
	for _, v := range []string{"10s", "2.5", "0", "-1", "abc"} {
		step, rdb := newAsyncTestStep(t, nil)
		reqCtx, rec := asyncReqCtx(t, `{"model":"test-model"}`, map[string]string{defaultModeHeader: "enqueue", defaultTenantHeader: "team-a", defaultTimeoutHeader: v})
		err := step.Execute(log.IntoContext(t.Context(), log.Log), reqCtx)
		keys := rdb.Keys(t.Context(), "*").Val()
		t.Logf("%q: err=%v code=%d body=%s keys=%v now=%d", v, err, rec.Code, rec.Body.String(), keys, time.Now().Unix())
		for _, k := range keys {
			if z, e := rdb.ZRangeWithScores(t.Context(), k, 0, -1).Result(); e == nil && len(z) > 0 { t.Logf("  %s score=%v", k, z[0].Score) }
		}
	}
}

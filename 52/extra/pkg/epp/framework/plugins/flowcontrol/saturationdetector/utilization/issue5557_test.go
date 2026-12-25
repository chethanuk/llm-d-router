package utilization

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

// Seven idle endpoints and one busy one: the pool still has room, so saturation must stay below the
// 1.0 dispatch gate however long the busy endpoint's queue is.
func TestSaturation_OneLongQueueDoesNotSaturatePoolWithIdleEndpoints(t *testing.T) {
	for _, queue := range []int{5, 20, 40, 80} {
		t.Run(fmt.Sprintf("queue=%d", queue), func(t *testing.T) {
			plugin, err := UtilizationDetectorFactory("d",
				fwkplugin.StrictDecoder([]byte(`{"metricsStalenessThreshold": "1h"}`)),
				fwkplugin.NewEppHandle(t.Context(), func() []types.NamespacedName { return nil }))
			require.NoError(t, err)
			detector := plugin.(*Detector)

			now := time.Now()
			pool := []fwkdl.Endpoint{makePodMetric("busy", queue, 0.95, now)}
			sched := []fwksched.Endpoint{makeSchedulingEndpoint("busy", queue, 0.95, now)}
			for i := range 7 {
				name := fmt.Sprintf("idle-%d", i)
				pool = append(pool, makePodMetric(name, 0, 0.2, now))
				sched = append(sched, makeSchedulingEndpoint(name, 0, 0.2, now))
			}

			// Precondition: the detector's own filter keeps exactly the seven idle endpoints.
			require.Equal(t, sched[1:], detector.Filter(t.Context(), nil, sched))
			require.Less(t, detector.Saturation(t.Context(), pool), 1.0)
		})
	}
}

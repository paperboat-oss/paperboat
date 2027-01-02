package contracttest

import (
	"testing"

	"github.com/paperboat-oss/paperboat/edge/internal/telemetry"
	sharedcontract "github.com/paperboat-oss/paperboat/shared/telemetry/contracttest"
)

func TestTelemetryHealthV1EdgeSnapshotContract(t *testing.T) {
	sharedcontract.VerifyHealthV1(t, telemetry.NewHealthTracker)
}

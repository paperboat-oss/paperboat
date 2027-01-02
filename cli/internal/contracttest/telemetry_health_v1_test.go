package contracttest

import (
	"testing"

	runtimehealth "github.com/paperboat-oss/paperboat/cli/internal/hostruntime/health"
	sharedcontract "github.com/paperboat-oss/paperboat/shared/telemetry/contracttest"
)

func TestTelemetryHealthV1HostSnapshotContract(t *testing.T) {
	sharedcontract.VerifyHealthV1(t, runtimehealth.NewHealthTracker)
}

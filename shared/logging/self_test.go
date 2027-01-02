package logging

import "testing"

func TestRecordsFromReportingPackagesAreRecognised(t *testing.T) {
	for function, own := range map[string]bool{
		"github.com/paperboat-oss/paperboat/shared/reporting.(*Reporter).report":                      true,
		"github.com/paperboat-oss/paperboat/shared/logging.(*Bridge).send":                            true,
		"github.com/getsentry/sentry-go.(*HTTPTransport).worker":                                      true,
		"github.com/getsentry/sentry-go/internal/telemetry.(*Processor).run":                          true,
		"github.com/paperboat-oss/paperboat/shared/reporting_test.TestSomething":                      false,
		"github.com/paperboat-oss/paperboat/shared/logging_test.TestSomething":                        false,
		"github.com/paperboat-oss/paperboat/edge/internal/edgehttp.(*requestLifecycle).reportFailure": false,
		"main.serve": false,
	} {
		if reportingItself(function) != own {
			t.Errorf("reportingItself(%q) = %v", function, !own)
		}
	}
}

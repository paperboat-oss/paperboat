package routes

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/paperboat-oss/paperboat/server/ee/billing"
	"github.com/paperboat-oss/paperboat/server/internal/httpapi"
)

// The core maps the operator errors of server/ee to the same answers as its own.
func TestOperatorBillingErrorsAreAnsweredAsOperatorErrors(t *testing.T) {
	for err, status := range map[error]int{
		billing.ErrOperatorBillingForbidden: http.StatusForbidden,
		billing.ErrOperatorBillingInvalid:   http.StatusBadRequest,
		billing.ErrOperatorBillingNotFound:  http.StatusNotFound,
		billing.ErrOperatorBillingConflict:  http.StatusConflict,
	} {
		w := httptest.NewRecorder()
		if !httpapi.OperatorMutationError(w, httptest.NewRequest(http.MethodPut, "/v1/admin/plans/free", nil), err) || w.Code != status {
			t.Errorf("%v: %d, want %d", err, w.Code, status)
		}
	}
}

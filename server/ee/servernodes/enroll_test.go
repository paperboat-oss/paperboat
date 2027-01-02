package servernodes

import (
	"errors"
	"strings"
	"testing"
)

func TestPublicDialAddressRefusesInternalTargets(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "10.0.0.5", "169.254.169.254", "100.64.0.1", "100.127.255.254", "[::1]", "[fd00::5]", "[::ffff:100.64.0.1]"} {
		if got, err := publicDialAddress(t.Context(), host+":443"); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %q %v, want ErrInvalid", host, got, err)
		}
	}
	for _, address := range []string{"8.8.8.8:443", "100.128.0.1:443"} {
		// the resolver may give an IPv4 address in its IPv6 form, which dials the same
		got, err := publicDialAddress(t.Context(), address)
		if err != nil || strings.Replace(strings.Replace(got, "[::ffff:", "", 1), "]", "", 1) != address {
			t.Errorf("%s: %q %v", address, got, err)
		}
	}
}

package httptransport

import "testing"

func TestParseLocalHTTPSTakesOnlyLoopbackAndNames(t *testing.T) {
	if l, err := ParseLocalHTTPS(""); l != nil || err != nil || l.Serves("app.example.test") {
		t.Fatalf("no rule: %v %v", l, err)
	}
	if l, err := ParseLocalHTTPS("127.0.0.1:7281 app.example.test my--shop.example.test xn--a.example.test"); err != nil || !l.Serves("app.example.test") || !l.Serves("my--shop.example.test") || !l.Serves("xn--a.example.test") || l.Serves("other.example.test") {
		t.Fatalf("three names: %v %v", l, err)
	}
	for _, bad := range []string{"127.0.0.1:7281", "192.0.2.1:443 app.example.test", "localhost:7281 app.example.test", "127.0.0.1:0 app.example.test", "127.0.0.1:7281 *.example.test", "127.0.0.1:7281 App.example.test"} {
		if _, err := ParseLocalHTTPS(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

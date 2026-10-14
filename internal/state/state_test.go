package state

import (
	"net"
	"testing"
)

func TestListenWithFallbackAndJoinCode(t *testing.T) {
	// Occupy a port first to force automatic port rotation.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen occupied: %v", err)
	}
	defer occupied.Close()

	ln, port, err := ListenWithFallback(occupied.Addr().String())
	if err != nil {
		t.Fatalf("ListenWithFallback failed: %v", err)
	}
	defer ln.Close()

	occPort := occupied.Addr().(*net.TCPAddr).Port
	if port == 0 || port == occPort {
		t.Fatalf("expected rotated free port != %d, got %d", occPort, port)
	}

	orig := HubInfo{HubURL: "http://100.64.0.10:7337", Token: "secret-abc"}
	code := EncodeJoinCode(orig)
	dec, err := DecodeJoinCode(code)
	if err != nil {
		t.Fatalf("DecodeJoinCode: %v", err)
	}
	if dec.HubURL != orig.HubURL || dec.Token != orig.Token {
		t.Fatalf("round-trip mismatch: got %+v want %+v", dec, orig)
	}
}

package messaging

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ride-sharing/shared/contracts"

	"github.com/gorilla/websocket"
)

// newTestServer serves a WebSocket endpoint that registers each connection under the
// ?userID= query parameter, the same way the API gateway does.
func newTestServer(t *testing.T, cm *ConnectionManager) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := cm.Upgrade(w, r)
		if err != nil {
			return
		}
		defer conn.Close()

		userID := r.URL.Query().Get("userID")
		if err := cm.Add(userID, conn); err != nil {
			_ = conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.ClosePolicyViolation, err.Error()))
			return
		}
		defer cm.Remove(userID, conn)

		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func dial(t *testing.T, srv *httptest.Server, userID string, header http.Header) (*websocket.Conn, error) {
	t.Helper()
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/?userID=" + userID
	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err == nil {
		t.Cleanup(func() { conn.Close() })
	}
	return conn, err
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConnectionManager_SecondConnectionCannotTakeOver(t *testing.T) {
	cm := NewConnectionManager(nil)
	srv := newTestServer(t, cm)

	victim, err := dial(t, srv, "driver-1", nil)
	if err != nil {
		t.Fatalf("victim dial: %v", err)
	}
	waitFor(t, func() bool { _, ok := cm.Get("driver-1"); return ok })
	victimConn, _ := cm.Get("driver-1")

	attacker, err := dial(t, srv, "driver-1", nil)
	if err != nil {
		t.Fatalf("attacker dial: %v", err)
	}

	// The attacker's connection is closed by the server with a policy violation.
	_ = attacker.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = attacker.ReadMessage()
	if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatalf("attacker read err = %v, want policy-violation close", err)
	}

	// Closing the attacker's connection must not unregister the victim.
	if conn, ok := cm.Get("driver-1"); !ok || conn != victimConn {
		t.Fatal("victim connection was replaced or removed")
	}

	// Messages for the ID still reach the victim.
	if err := cm.SendMessage("driver-1", contracts.WSMessage{Type: "ping"}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	_ = victim.SetReadDeadline(time.Now().Add(2 * time.Second))
	var got contracts.WSMessage
	if err := victim.ReadJSON(&got); err != nil || got.Type != "ping" {
		t.Fatalf("victim got %+v, err %v", got, err)
	}

	// Once the victim disconnects, the ID is free again.
	victim.Close()
	waitFor(t, func() bool { _, ok := cm.Get("driver-1"); return !ok })
}

func TestConnectionManager_AddAndRemoveOnlyOwnConnection(t *testing.T) {
	cm := NewConnectionManager(nil)
	first, second := new(websocket.Conn), new(websocket.Conn)

	if err := cm.Add("user", first); err != nil {
		t.Fatalf("first Add: %v", err)
	}
	if err := cm.Add("user", second); !errors.Is(err, ErrConnectionExists) {
		t.Fatalf("second Add err = %v, want ErrConnectionExists", err)
	}

	cm.Remove("user", second)
	if conn, ok := cm.Get("user"); !ok || conn != first {
		t.Fatal("Remove with a different connection removed the registered one")
	}

	cm.Remove("user", first)
	if _, ok := cm.Get("user"); ok {
		t.Fatal("Remove with the registered connection did not remove it")
	}
}

func TestConnectionManager_OriginCheck(t *testing.T) {
	cm := NewConnectionManager([]string{"http://localhost:3000"})
	srv := newTestServer(t, cm)

	cases := []struct {
		name    string
		origin  string
		allowed bool
	}{
		{"allowed origin", "http://localhost:3000", true},
		{"no origin header", "", true},
		{"other origin", "https://evil.example", false},
		{"lookalike origin", "http://localhost:3000.evil.example", false},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			if tc.origin != "" {
				header.Set("Origin", tc.origin)
			}
			_, err := dial(t, srv, "user-"+string(rune('a'+i)), header)
			if tc.allowed && err != nil {
				t.Fatalf("dial failed: %v", err)
			}
			if !tc.allowed && err == nil {
				t.Fatal("dial from disallowed origin succeeded")
			}
		})
	}
}

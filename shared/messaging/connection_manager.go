package messaging

import (
	"errors"
	"log"
	"net/http"
	"strings"
	"sync"

	"ride-sharing/shared/contracts"

	"github.com/gorilla/websocket"
)

var (
	ErrConnectionNotFound = errors.New("connection not found")
	// ErrConnectionExists is returned when a user ID already has an open connection.
	ErrConnectionExists = errors.New("a connection for this user is already open")
)

// connWrapper is a wrapper around the websocket connection to allow for thread-safe operations
// This is necessary because the websocket connection is not thread-safe
type connWrapper struct {
	conn  *websocket.Conn
	mutex sync.Mutex
}

type ConnectionManager struct {
	connections map[string]*connWrapper // Local connections storage (userId -> connection)
	mutex       sync.RWMutex
	upgrader    websocket.Upgrader
}

// Note that on multiple instances of the API gateway, the connection manager needs to store the connections on a separate shared storage.
//
// allowedOrigins lists the browser origins (e.g. "http://localhost:3000") allowed to open a
// WebSocket. Browser requests from any other origin are refused, so a third-party page
// cannot open a socket on a visitor's behalf.
func NewConnectionManager(allowedOrigins []string) *ConnectionManager {
	return &ConnectionManager{
		connections: make(map[string]*connWrapper),
		upgrader: websocket.Upgrader{
			CheckOrigin: OriginChecker(allowedOrigins),
		},
	}
}

// OriginChecker returns a CheckOrigin function that accepts requests without an Origin header
// (non-browser clients, same as gorilla's default) and browser requests whose Origin exactly
// matches one of allowedOrigins.
func OriginChecker(allowedOrigins []string) func(r *http.Request) bool {
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		o = strings.TrimRight(strings.TrimSpace(o), "/")
		if o != "" {
			allowed[strings.ToLower(o)] = struct{}{}
		}
	}

	return func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true
		}
		_, ok := allowed[strings.ToLower(origin)]
		if !ok {
			log.Printf("Rejected WebSocket connection from origin %q", origin)
		}
		return ok
	}
}

func (cm *ConnectionManager) Upgrade(w http.ResponseWriter, r *http.Request) (*websocket.Conn, error) {
	conn, err := cm.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// Add registers conn for id. It refuses to replace an existing connection, so a client that
// learns another user's ID cannot take over their socket.
func (cm *ConnectionManager) Add(id string, conn *websocket.Conn) error {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()

	if _, exists := cm.connections[id]; exists {
		log.Printf("Rejected second connection for user %s", id)
		return ErrConnectionExists
	}

	cm.connections[id] = &connWrapper{
		conn:  conn,
		mutex: sync.Mutex{},
	}

	log.Printf("Added connection for user %s", id)
	return nil
}

// Remove unregisters id, but only if it is still mapped to conn. This keeps a closing
// connection from removing a different connection registered under the same ID.
func (cm *ConnectionManager) Remove(id string, conn *websocket.Conn) {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()

	if wrapper, exists := cm.connections[id]; exists && wrapper.conn == conn {
		delete(cm.connections, id)
	}
}

func (cm *ConnectionManager) Get(id string) (*websocket.Conn, bool) {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	wrapper, exists := cm.connections[id]
	if !exists {
		return nil, false
	}
	return wrapper.conn, true
}

func (cm *ConnectionManager) SendMessage(id string, message contracts.WSMessage) error {
	cm.mutex.RLock()
	wrapper, exists := cm.connections[id]
	cm.mutex.RUnlock()

	if !exists {
		return ErrConnectionNotFound
	}

	wrapper.mutex.Lock()
	defer wrapper.mutex.Unlock()

	return wrapper.conn.WriteJSON(message)
}

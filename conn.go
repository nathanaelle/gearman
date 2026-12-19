package gearman // import "github.com/nathanaelle/gearman/v2"

import (
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type (
	// Conn describe a connection
	Conn interface {
		io.Writer
		io.Reader
		io.Closer
		SetReadDeadline(time.Time)
		SetWriteDeadline(time.Time)
		Redial()
		String() string
		CounterAdd(int32)
		IsZeroCounter() bool
	}

	netConn struct {
		lock             *sync.Mutex
		closed           int32
		counter          int32
		network, address string
		conn             atomic.Value
	}
)

// NetConn return a gearman.Conn for a network connection
func NetConn(network, address string) Conn {
	nc := &netConn{
		lock:    new(sync.Mutex),
		network: network,
		address: address,
	}

	return nc
}

func (nc *netConn) Close() error {
	if !nc.isNotClosed() {
		return nil
	}
	atomic.AddInt32(&nc.closed, 1)
	conn := nc.conn.Load()
	if conn != nil {
		return conn.(io.Closer).Close()
	}
	return nil
}

func (nc *netConn) String() string {
	return fmt.Sprintf("%s[%s]", nc.network, nc.address)
}

func (nc *netConn) Redial() {
	// même verrou que dialIfNone : pas de Dial concurrent (fuite de descripteur)
	nc.lock.Lock()
	defer nc.lock.Unlock()

	if conn := nc.conn.Load(); conn != nil {
		conn.(io.Closer).Close()
	}

	if nc.isNotClosed() {
		// borné : un hôte injoignable sans RST ne doit pas figer l'émetteur
		conn, err := net.DialTimeout(nc.network, nc.address, IOTimeout)
		if conn != nil {
			nc.conn.Store(conn)
		}
		if err != nil {
			time.Sleep(RetryTimeout)
		}
	}
}

func (nc *netConn) Read(b []byte) (int, error) {
	return nc.nc().Read(b)
}

func (nc *netConn) SetReadDeadline(t time.Time) {
	nc.nc().SetReadDeadline(t)
}

func (nc *netConn) SetWriteDeadline(t time.Time) {
	nc.nc().SetWriteDeadline(t)
}

func (nc *netConn) Write(b []byte) (int, error) {
	return nc.nc().Write(b)
}

func (nc *netConn) CounterAdd(d int32) {
	atomic.AddInt32(&nc.counter, d)
}

func (nc *netConn) resetCounter() {
	atomic.StoreInt32(&nc.counter, 0)
}

func (nc *netConn) IsZeroCounter() bool {
	return atomic.LoadInt32(&nc.counter) == 0
}

func (nc *netConn) isNotClosed() bool {
	return atomic.LoadInt32(&nc.closed) == 0
}

func (nc *netConn) nc() net.Conn {
	for nc.isNotClosed() {
		if c := nc.conn.Load(); c != nil {
			if conn, ok := c.(net.Conn); ok {
				return conn
			}
		}
		nc.dialIfNone()
	}
	return &nullConn{nc.network, nc.address}
}

// dialIfNone établit la connexion quand aucune n'est stockée (premier Dial
// raté, serveur pas encore à l'écoute). Sans cela, nc() attendait à vie une
// connexion que seul Redial — déclenché sur EOF ou erreur d'écriture, donc
// jamais tant que nc() bloque — pouvait créer. Le verrou évite des Dial
// concurrents ; un échec attend RetryTimeout avant le prochain essai.
func (nc *netConn) dialIfNone() {
	nc.lock.Lock()
	defer nc.lock.Unlock()

	if nc.conn.Load() != nil || !nc.isNotClosed() {
		return
	}

	conn, err := net.DialTimeout(nc.network, nc.address, IOTimeout)
	if err != nil {
		time.Sleep(RetryTimeout)
		return
	}
	nc.conn.Store(conn)

	// Close a pu passer pendant le Dial : ne pas laisser fuir la connexion.
	if !nc.isNotClosed() {
		conn.Close()
	}
}

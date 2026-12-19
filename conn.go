package gearman // import "github.com/nathanaelle/gearman/v2"

import (
	"context"
	"fmt"
	"io"
	"log"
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
		ctx              atomic.Value // ctxBox ; lié par le pool (bindContext)
		logger           *log.Logger  // nil : silence

		// état de panne, protégé par lock (tous les Dial le tiennent)
		failing   bool
		failSince time.Time
		failures  int
	}

	ctxBox struct{ ctx context.Context }
)

// ConnOption configure un netConn (cf. NetConn).
type ConnOption func(*netConn)

// WithLogger journalise les pannes de connexion : une ligne au premier échec
// de Dial d'une panne, une ligne au rétablissement (durée, nombre d'essais).
// Jamais une ligne par tentative. Sans logger (ou nil) : silence.
func WithLogger(l *log.Logger) ConnOption {
	return func(nc *netConn) { nc.logger = l }
}

// NetConn return a gearman.Conn for a network connection
func NetConn(network, address string, opts ...ConnOption) Conn {
	nc := &netConn{
		lock:    new(sync.Mutex),
		network: network,
		address: address,
	}
	for _, opt := range opts {
		opt(nc)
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

	if nc.alive() {
		nc.dialLocked()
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

// bindContext lie la connexion au contexte de son pool : à l'annulation, les
// Dial et attentes en cours s'interrompent et nc() rend la main (nullConn).
func (nc *netConn) bindContext(ctx context.Context) {
	if ctx != nil {
		nc.ctx.Store(ctxBox{ctx})
	}
}

func (nc *netConn) context() context.Context {
	if b, ok := nc.ctx.Load().(ctxBox); ok {
		return b.ctx
	}
	return context.Background()
}

// alive : ni fermée, ni contexte annulé.
func (nc *netConn) alive() bool {
	return nc.isNotClosed() && nc.context().Err() == nil
}

// waitConn attend qu'une connexion existe (ou l'arrêt). Les appelants qui
// posent une deadline l'appellent AVANT de la calculer : sinon le temps passé
// à attendre le Dial est décompté et la première écriture expire d'emblée.
func (nc *netConn) waitConn() {
	nc.nc()
}

// nc renvoie la connexion courante, en la créant si besoin. Après annulation
// du contexte, une connexion EXISTANTE reste servie (un WORK_COMPLETE en vol
// doit partir) ; seule l'ouverture de nouvelles connexions s'arrête.
func (nc *netConn) nc() net.Conn {
	for nc.isNotClosed() {
		if c := nc.conn.Load(); c != nil {
			if conn, ok := c.(net.Conn); ok {
				return conn
			}
		}
		if nc.context().Err() != nil {
			break
		}
		nc.dialIfNone()
	}
	return &nullConn{nc.network, nc.address}
}

// dialIfNone établit la connexion quand aucune n'est stockée (premier Dial
// raté, serveur pas encore à l'écoute). Sans cela, nc() attendait à vie une
// connexion que seul Redial — déclenché sur EOF ou erreur d'écriture, donc
// jamais tant que nc() bloque — pouvait créer. Le verrou évite des Dial
// concurrents.
func (nc *netConn) dialIfNone() {
	nc.lock.Lock()
	defer nc.lock.Unlock()

	if nc.conn.Load() != nil || !nc.alive() {
		return
	}
	nc.dialLocked()
}

// dialLocked : un essai de Dial borné par IOTimeout et par le contexte ; sur
// échec, attente interruptible de RetryTimeout. Verrou tenu par l'appelant.
func (nc *netConn) dialLocked() {
	ctx := nc.context()
	dctx, cancel := context.WithTimeout(ctx, IOTimeout)
	conn, err := new(net.Dialer).DialContext(dctx, nc.network, nc.address)
	cancel()

	if err != nil {
		nc.noteFailure(err)
		t := time.NewTimer(RetryTimeout)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
		return
	}

	nc.conn.Store(conn)
	nc.noteSuccess()

	// Close ou annulation pendant le Dial : ne pas laisser fuir la connexion.
	if !nc.alive() {
		conn.Close()
	}
}

func (nc *netConn) noteFailure(err error) {
	nc.failures++
	if nc.failing {
		return
	}
	nc.failing = true
	nc.failSince = time.Now()
	if nc.logger != nil && nc.context().Err() == nil {
		nc.logger.Printf("gearman: dial %s failed: %v (retrying every %v)", nc.address, err, RetryTimeout)
	}
}

func (nc *netConn) noteSuccess() {
	if !nc.failing {
		return
	}
	if nc.logger != nil {
		nc.logger.Printf("gearman: reconnected to %s after %v (%d failed attempts)",
			nc.address, time.Since(nc.failSince).Round(time.Millisecond), nc.failures)
	}
	nc.failing = false
	nc.failures = 0
}

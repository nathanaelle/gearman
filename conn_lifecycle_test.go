package gearman

import (
	"bytes"
	"context"
	"log"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Invariants du cycle de vie de netConn :
//   L1  contexte annulé alors que le serveur n'a jamais été joignable : les
//       appels bloqués (AddHandler) rendent la main et les goroutines du pool
//       se terminent — nc() ne boucle pas au-delà de l'arrêt.
//   L2  serveur apparu après une attente > IOTimeout : la première connexion
//       établie sert (elle reçoit le CAN_DO) ; pas de connexion jetable due à
//       une deadline calculée avant l'attente.
//   L3  avec WithLogger : UNE ligne au début d'une panne de connexion (pas une
//       par tentative) et UNE au rétablissement ; sans logger : silence.

// syncBuf : tampon partagé entre le logger (goroutines du pool) et le test.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func TestNetConn_L1_CancelReleasesBlockedCallsAndGoroutines(t *testing.T) {
	base := runtime.NumGoroutine()
	addr := freeAddr(t) // personne n'écoutera jamais

	ctx, cancel := context.WithCancel(context.Background())
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", addr))
	returned := make(chan struct{})
	go func() {
		w.AddHandler(probeFn, probeJob())
		close(returned)
	}()

	time.Sleep(300 * time.Millisecond)
	cancel()

	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("L1 : AddHandler toujours bloqué 2 s après l'annulation du contexte")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && runtime.NumGoroutine() > base+1 {
		time.Sleep(50 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+1 {
		t.Fatalf("L1 : %d goroutines restent après l'arrêt (base %d)", n, base)
	}
}

func TestNetConn_L2_FirstConnectionServesAfterLongWait(t *testing.T) {
	addr := freeAddr(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", addr))
	go w.AddHandler(probeFn, probeJob())

	time.Sleep(IOTimeout + time.Second) // attente plus longue que la deadline d'écriture
	s := newSrv(t, addr)
	defer s.down()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && (s.first() == nil || !s.first().has(probeFn)) {
		time.Sleep(50 * time.Millisecond)
	}
	if s.first() == nil || !s.first().has(probeFn) {
		t.Fatal("L2 : la première connexion établie n'a pas reçu le CAN_DO (deadline périmée ?)")
	}
	time.Sleep(IOTimeout) // laisser une éventuelle reconnexion parasite se produire
	s.mu.Lock()
	n := len(s.conns)
	s.mu.Unlock()
	if n != 1 {
		t.Fatalf("L2 : %d connexions acceptées, 1 attendue", n)
	}
}

func TestNetConn_L3_LogsOncePerOutageAndOnRecovery(t *testing.T) {
	addr := freeAddr(t)
	var buf syncBuf
	logger := log.New(&buf, "", 0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", addr, WithLogger(logger)))
	go w.AddHandler(probeFn, probeJob())

	time.Sleep(time.Second) // ~20 tentatives à RetryTimeout = 50 ms
	s := newSrv(t, addr)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && (s.last() == nil || !s.last().has(probeFn)) {
		time.Sleep(50 * time.Millisecond)
	}
	if s.last() == nil || !s.last().has(probeFn) {
		t.Fatal("pas connecté")
	}

	out := buf.String()
	if got := strings.Count(out, "dial "+addr+" failed"); got != 1 {
		t.Fatalf("L3 : %d lignes d'échec pour une panne, 1 attendue :\n%s", got, out)
	}
	if got := strings.Count(out, "reconnected to "+addr); got != 1 {
		t.Fatalf("L3 : %d lignes de rétablissement, 1 attendue :\n%s", got, out)
	}
	s.down()
}

func TestNetConn_L3_NilLoggerIsSilentAndSafe(t *testing.T) {
	c := NetConn("tcp", freeAddr(t), WithLogger(nil))
	c.Redial() // échec de dial sans logger : ni panique ni sortie
	c.Close()
}

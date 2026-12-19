package gearman

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/nathanaelle/gearman/v2/protocol"
)

// Tests de stress de reconnexion (issus d'une relecture adversariale) :
//   S1 AddHandler concurrents pendant des redémarrages en rafale : aucun
//      interblocage, et la connexion finale reçoit toutes les fonctions.
//   S2 serveur tombé + Send bloqué : le nombre de goroutines reste borné.
//   S3 compteur de GRAB_JOB non nul au moment de la coupure : le worker se
//      ré-annonce quand même (les GRAB_JOB en vol sont perdus avec la connexion).
//   S4 contexte annulé, connexion saine : un Send en vol est quand même écrit.
//   S5 fonction retirée : elle n'est PAS ré-annoncée après redémarrage.

// srv : faux serveur qui journalise, par connexion acceptée, les octets reçus.
type srv struct {
	mu    sync.Mutex
	ln    net.Listener
	addr  string
	conns []*srvConn
}
type srvConn struct {
	c    net.Conn
	mu   sync.Mutex
	data []byte
}

func (s *srvConn) has(sub string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Contains(s.data, []byte(sub))
}

func newSrv(t *testing.T, addr string) *srv {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skip(err)
	}
	s := &srv{ln: ln, addr: ln.Addr().String()}
	s.serve(ln)
	return s
}
func (s *srv) serve(ln net.Listener) {
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			sc := &srvConn{c: c}
			s.mu.Lock()
			s.conns = append(s.conns, sc)
			s.mu.Unlock()
			go func() {
				buf := make([]byte, 4096)
				for {
					n, err := c.Read(buf)
					sc.mu.Lock()
					sc.data = append(sc.data, buf[:n]...)
					sc.mu.Unlock()
					if err != nil {
						return
					}
				}
			}()
		}
	}()
}
func (s *srv) last() *srvConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.conns) == 0 {
		return nil
	}
	return s.conns[len(s.conns)-1]
}
func (s *srv) killConns() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		c.c.Close()
	}
}
func (s *srv) down() { s.ln.Close(); s.killConns() }
func (s *srv) up(t *testing.T) {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		t.Skip(err)
	}
	s.ln = ln
	s.serve(ln)
}

func dump(t *testing.T) {
	pprof.Lookup("goroutine").WriteTo(os.Stderr, 1)
}

// A : AddHandler concurrents pendant des redémarrages en rafale.
func TestWorker_S1_AddHandlerVsRestartStress(t *testing.T) {
	s := newSrv(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", s.addr))

	const N = 40
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(i*60) * time.Millisecond)
			w.AddHandler(fmt.Sprintf("fn-%03d", i), probeJob())
		}(i)
	}
	// chaos : 3s de coupures (connexions seules, puis listener) toutes les ~150ms
	end := time.Now().Add(3 * time.Second)
	for k := 0; time.Now().Before(end); k++ {
		time.Sleep(150 * time.Millisecond)
		if k%4 == 3 {
			s.down()
			time.Sleep(120 * time.Millisecond)
			s.up(t)
		} else {
			s.killConns()
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		dump(t)
		t.Fatal("S1 : AddHandler bloqués (interblocage ?)")
	}
	// état final : une connexion stable doit avoir reçu TOUTES les fonctions
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if c := s.last(); c != nil {
			ok := true
			for i := 0; i < N; i++ {
				if !c.has(fmt.Sprintf("fn-%03d", i)) {
					ok = false
					break
				}
			}
			if ok {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	dump(t)
	t.Fatal("S1 : la connexion finale n'a pas reçu toutes les fonctions")
}

// B : serveur tombé + un Send en cours ⇒ croissance de goroutines (wake) ?
func TestWorker_S2_GoroutinesBoundedWhileServerDown(t *testing.T) {
	s := newSrv(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", s.addr))
	w.AddHandler(probeFn, probeJob())
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (s.last() == nil || !s.last().has(probeFn)) {
		time.Sleep(20 * time.Millisecond)
	}
	if s.last() == nil || !s.last().has(probeFn) {
		t.Fatal("pas connecté")
	}
	base := runtime.NumGoroutine()
	s.down()
	time.Sleep(300 * time.Millisecond)
	go w.AddHandler("late-fn", probeJob())
	var samples []int
	for i := 0; i < 4; i++ {
		time.Sleep(2 * time.Second)
		samples = append(samples, runtime.NumGoroutine())
	}
	t.Logf("base=%d échantillons toutes les 2s (serveur down) = %v", base, samples)
	s.up(t)
	time.Sleep(4 * time.Second)
	t.Logf("après retour du serveur : %d goroutines ; last conn a late-fn=%v", runtime.NumGoroutine(), s.last() != nil && s.last().has("late-fn"))
	for _, n := range samples {
		if n > base+10 {
			t.Errorf("S2 : goroutines non bornées : %v (base %d)", samples, base)
			break
		}
	}
	if false {
		t.Errorf("S2 : croissance non bornée de goroutines : %v (base %d)", samples, base)
	}
}

// C : compteur non nul (NOOP reçu, GRAB_JOB envoyés) puis redémarrage avec serveur
// down pendant le Redial : le worker se ré-annonce-t-il ?
func TestWorker_S3_NonZeroCounterThenRestart(t *testing.T) {
	s := newSrv(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", s.addr))
	w.AddHandler(probeFn, probeJob())
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (s.last() == nil || !s.last().has(probeFn)) {
		time.Sleep(20 * time.Millisecond)
	}
	c := s.last()
	if c == nil || !c.has(probeFn) {
		t.Fatal("pas connecté")
	}
	protocol.PktNoop.WriteTo(c.c) // worker : counter += 2, GRAB_JOB envoyés, jamais de NO_JOB
	time.Sleep(500 * time.Millisecond)
	s.down()
	time.Sleep(IOTimeout + time.Second)
	s.up(t)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c := s.last(); c != nil && c.has(probeFn) && c != s.first() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("S3 : aucune ré-annonce après redémarrage (compteur resté non nul)")
}

// D : ctx annulé, connexion encore saine : un Send en vol est-il écrit ?
func TestWorker_S4_SendAfterCancelOnHealthyConn(t *testing.T) {
	s := newSrv(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", s.addr))
	w.AddHandler(probeFn, probeJob())
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (s.last() == nil || !s.last().has(probeFn)) {
		time.Sleep(20 * time.Millisecond)
	}
	c := s.last()
	if c == nil || !c.has(probeFn) {
		t.Fatal("pas connecté")
	}
	cancel()
	pe := w.(*worker).pool.emitters()[0]
	pe.Send(protocol.BuildPacket(protocol.CanDo, protocol.Opacify([]byte("after-cancel"))))
	time.Sleep(300 * time.Millisecond)
	if !c.has("after-cancel") {
		t.Error("S4 : paquet envoyé après cancel (conn saine) NON écrit")
	}
}

func (s *srv) first() *srvConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.conns) == 0 {
		return nil
	}
	return s.conns[0]
}

// S5 : une fonction retirée n'est pas ré-annoncée après redémarrage.
func TestWorker_S5_DeletedHandlerIsNotReannounced(t *testing.T) {
	s := newSrv(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", s.addr))
	w.AddHandler(probeFn, probeJob())
	w.AddHandler("gone-fn", probeJob())
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (s.last() == nil || !s.last().has("gone-fn")) {
		time.Sleep(20 * time.Millisecond)
	}
	first := s.last()
	if first == nil || !first.has("gone-fn") {
		t.Fatal("pas connecté")
	}
	w.DelHandler("gone-fn")
	time.Sleep(200 * time.Millisecond)
	s.down()
	time.Sleep(IOTimeout + time.Second)
	s.up(t)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c := s.last(); c != nil && c != first && c.has(probeFn) {
			time.Sleep(200 * time.Millisecond)
			if c.has("gone-fn") {
				t.Fatal("S5 : fonction retirée ré-annoncée après redémarrage")
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("S5 : pas de ré-annonce après redémarrage")
}

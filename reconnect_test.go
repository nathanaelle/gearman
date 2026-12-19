package gearman

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// Invariants de reconnexion d'un worker (RUNNERS-13, girafon) :
//   R1  serveur redémarré à chaud (connexion coupée, nouveau accept) : le worker
//       DOIT ré-annoncer ses fonctions (CAN_DO) sur la nouvelle connexion.
//   R2  serveur démarré APRÈS le worker et ses AddHandler : le worker DOIT
//       annoncer ses fonctions dès que le serveur écoute.
// Un interblocage de verrous (pool.Lock contre verrou de l'emitter, ou
// ré-entrance de l'emitter via reconnect) viole R1/R2 sans erreur visible.

const probeFn = "reconnect-probe-fn"

// waitCanDo lit c jusqu'à voir le nom de fonction (contenu d'un CAN_DO).
func waitCanDo(c net.Conn, d time.Duration) bool {
	c.SetReadDeadline(time.Now().Add(d))
	var seen []byte
	buf := make([]byte, 4096)
	for {
		n, err := c.Read(buf)
		seen = append(seen, buf[:n]...)
		if bytes.Contains(seen, []byte(probeFn)) {
			return true
		}
		if err != nil {
			return false
		}
	}
}

func acceptWithin(t *testing.T, ln net.Listener, d time.Duration) net.Conn {
	t.Helper()
	ch := make(chan net.Conn, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			ch <- c
		}
	}()
	select {
	case c := <-ch:
		return c
	case <-time.After(d):
		t.Fatal("aucune connexion du worker")
		return nil
	}
}

func probeJob() Job {
	return JobHandler(func(io.Reader, io.Writer) error { return nil })
}

func TestWorker_R1_ReannouncesAfterServerRestart(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", ln.Addr().String()))
	w.AddHandler(probeFn, probeJob())

	c1 := acceptWithin(t, ln, 3*time.Second)
	if !waitCanDo(c1, 3*time.Second) {
		t.Fatal("pas de CAN_DO sur la première connexion")
	}
	// redémarrage du serveur : arrêt plus long que IOTimeout, puis réécoute
	addr := ln.Addr().String()
	c1.Close()
	ln.Close()
	time.Sleep(IOTimeout + time.Second)
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("port %s repris : %v", addr, err)
	}
	defer ln.Close()

	c2 := acceptWithin(t, ln, 8*time.Second)
	defer c2.Close()
	if !waitCanDo(c2, 8*time.Second) {
		t.Fatal("R1 : fonctions non ré-annoncées après redémarrage du serveur")
	}
}

func TestWorker_R2_AnnouncesWhenServerComesUpLate(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWorker(ctx, nil)
	w.AddServers(NetConn("tcp", addr))
	go w.AddHandler(probeFn, probeJob()) // peut bloquer tant qu'aucun serveur n'écoute

	// retard supérieur à IOTimeout : la deadline d'écriture posée avant le Dial expire
	time.Sleep(IOTimeout + time.Second)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("port %s repris : %v", addr, err)
	}
	defer ln.Close()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		c := acceptWithin(t, ln, time.Until(deadline))
		ok := waitCanDo(c, 2*time.Second)
		c.Close()
		if ok {
			return
		}
	}
	t.Fatal("R2 : fonctions jamais annoncées au serveur démarré en retard")
}

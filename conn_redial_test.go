package gearman

import (
	"net"
	"testing"
	"time"
)

// Invariant : un netConn dont le premier Dial a échoué (serveur pas encore à
// l'écoute) DOIT finir par se connecter dès que le serveur écoute, sans qu'un
// tiers appelle Redial. Sinon nc() attend à vie une connexion que personne ne
// crée (worker figé au démarrage si gearmand est lent à ouvrir son port).
func TestNetConn_FirstDialFailureRecoversWhenServerComesUp(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close() // le port est libre : le premier Dial échouera

	c := NetConn("tcp", addr)
	defer c.Close()
	c.Redial() // échec attendu, aucune connexion stockée

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("port %s repris entre-temps : %v", addr, err)
	}
	defer ln.Close()
	accepted := make(chan struct{}, 1)
	go func() {
		if conn, err := ln.Accept(); err == nil {
			accepted <- struct{}{}
			conn.Close()
		}
	}()

	wrote := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("x"))
		wrote <- err
	}()

	select {
	case <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("aucune connexion établie 2s après l'ouverture du serveur : nc() ne redial pas")
	}
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatalf("Write après reconnexion : %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Write toujours bloqué après l'ouverture du serveur")
	}
}

// Invariant : un netConn fermé ne redial pas (nc() rend nullConn, pas de boucle).
func TestNetConn_ClosedDoesNotDial(t *testing.T) {
	c := NetConn("tcp", "127.0.0.1:1")
	c.Close()
	done := make(chan struct{})
	go func() { c.Write([]byte("x")); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Write sur netConn fermé bloque")
	}
}

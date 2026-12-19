package gearman // import "github.com/nathanaelle/gearman/v2"

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nathanaelle/gearman/v2/protocol"
)

var (
	IOTimeout    = 2 * time.Second
	RetryTimeout = 50 * time.Millisecond
)

// contextBinder : Conn que le pool lie à son contexte (netConn).
type contextBinder interface {
	bindContext(context.Context)
}

// connWaiter : Conn capable d'attendre sa connexion avant qu'on calcule une
// deadline (netConn). Pour les autres Conn, l'attente est sans objet.
type connWaiter interface {
	waitConn()
}

func waitConn(c Conn) {
	if w, ok := c.(connWaiter); ok {
		w.waitConn()
	}
}

// counterResetter : Conn dont le compteur de GRAB_JOB en vol peut être remis
// à zéro à la reconnexion (netConn ; non exporté pour ne pas élargir Conn).
type counterResetter interface {
	resetCounter()
}

type pool struct {
	sync.Mutex
	pool     map[Conn]PacketEmiter
	msgQueue chan<- Message
	ctx      context.Context
	handlers map[string]int32
}

func (p *pool) newPool(ctx context.Context, msgQueue chan<- Message) {
	p.pool = make(map[Conn]PacketEmiter)
	p.handlers = make(map[string]int32)
	p.msgQueue = msgQueue
	p.ctx = ctx
}

func (p *pool) addServer(server Conn) (PacketEmiter, error) {
	p.Lock()

	if _, ok := p.pool[server]; ok {
		p.Unlock()
		return nil, errors.New("server already exists: " + server.String())
	}

	if b, ok := server.(contextBinder); ok {
		b.bindContext(p.ctx)
	}
	pktemiter, reconnect := p.packetEmiter(server)
	p.pool[server] = pktemiter
	p.Unlock()

	reconnect()
	go p.rloop(server, pktemiter, reconnect)

	return pktemiter, nil
}

func (p *pool) listServers() []Conn {
	p.Lock()
	defer p.Unlock()

	list := make([]Conn, 0, len(p.pool))
	for k := range p.pool {
		list = append(list, k)
	}

	return list
}

// Ordre des verrous : verrou d'émission d'un serveur, PUIS p.Lock (bref,
// instantané seulement) — jamais l'inverse. Aucun envoi réseau ne se fait
// donc en tenant p.Lock : add/del copient l'état puis envoient hors verrou.

// emitters renvoie un instantané des émetteurs (sous p.Lock).
func (p *pool) emitters() []PacketEmiter {
	p.Lock()
	defer p.Unlock()

	list := make([]PacketEmiter, 0, len(p.pool))
	for _, pe := range p.pool {
		list = append(list, pe)
	}
	return list
}

// handlerNames renvoie un instantané des fonctions annoncées (sous p.Lock).
func (p *pool) handlerNames() []string {
	p.Lock()
	defer p.Unlock()

	list := make([]string, 0, len(p.handlers))
	for h := range p.handlers {
		list = append(list, h)
	}
	return list
}

func (p *pool) addHandler(h string) {
	p.Lock()
	if _, ok := p.handlers[h]; !ok {
		p.handlers[h] = 0
	}
	p.Unlock()

	canDo := protocol.BuildPacket(protocol.CanDo, protocol.Opacify([]byte(h)))
	for _, pe := range p.emitters() {
		pe.Send(canDo)
	}
}

func (p *pool) delHandler(h string) {
	p.Lock()
	delete(p.handlers, h) // sinon une reconnexion la ré-annoncerait
	p.Unlock()

	cantDo := protocol.BuildPacket(protocol.CantDo, protocol.Opacify([]byte(h)))
	for _, pe := range p.emitters() {
		pe.Send(cantDo)
	}
}

func (p *pool) delAllHandlers() {
	emitters := p.emitters()

	p.Lock()
	names := make([]string, 0, len(p.handlers))
	for h := range p.handlers {
		names = append(names, h)
	}
	p.handlers = make(map[string]int32) // sinon une reconnexion les ré-annoncerait
	p.Unlock()

	for _, h := range names {
		cantDo := protocol.BuildPacket(protocol.CantDo, protocol.Opacify([]byte(h)))
		for _, pe := range emitters {
			pe.Send(cantDo)
		}
	}
}

func (p *pool) rloop(server Conn, pktemiter PacketEmiter, reconnect func()) {
	var err error
	var pkt protocol.Packet
	defer server.Close()

	pf := protocol.NewPacketFactory(server, 1<<16)

	for {
		select {
		case <-p.ctx.Done():
			return

		default:
			waitConn(server)
			server.SetReadDeadline(time.Now().Add(IOTimeout))
			pkt, err = pf.Packet()

			switch {
			case err == nil:
				p.msgQueue <- Message{pktemiter, server, pkt}

			case isTimeout(err):

			case isEOF(err):
				reconnect()

			default:
				time.Sleep(IOTimeout)
				// log.Println(err)
			}
		}
	}
}

// packetEmiter renvoie l'émetteur d'un serveur et sa fonction de reconnexion.
// Les deux partagent le même verrou : écritures et redial d'un serveur sont
// sérialisés. Le chemin d'erreur d'écriture, qui tient déjà ce verrou,
// réannonce les fonctions en écrivant DIRECTEMENT sur la connexion — repasser
// par Send ré-entrerait dans le verrou (sync.Mutex n'est pas réentrant) et
// figerait le worker au premier redémarrage du serveur.
func (p *pool) packetEmiter(server Conn) (PacketEmiter, func()) {
	lock := &sync.Mutex{}
	var pe PacketEmiter

	// verrou tenu par l'appelant
	reconnectLocked := func() {
		server.Redial()
		// les GRAB_JOB en vol sont perdus avec l'ancienne connexion : sans
		// remise à zéro, la boucle du worker n'enverrait plus de PRE_SLEEP
		if r, ok := server.(counterResetter); ok {
			r.resetCounter()
		}
		for _, h := range p.handlerNames() {
			waitConn(server)
			server.SetWriteDeadline(time.Now().Add(IOTimeout))
			// une erreur ici est rattrapée par l'écriture suivante, qui
			// relance la reconnexion
			protocol.BuildPacket(protocol.CanDo, protocol.Opacify([]byte(h))).WriteTo(server)
		}
	}

	// réveil de la boucle du worker/client : envoi NON bloquant (l'écho n'est
	// qu'un réveil ; si la file est pleine, son consommateur est actif et un
	// réveil de plus n'apporterait rien). Bloquer ici, sous le verrou, figerait
	// l'émetteur si le consommateur attend ce verrou ; une goroutine par essai
	// fuirait tant que le serveur reste injoignable.
	wake := func() {
		select {
		case p.msgQueue <- Message{pe, server, protocol.PktInternalEchoPacket}:
		default:
		}
	}

	pe = newFuncPacketEmiter(func(data protocol.Packet, _ PacketEmiter) {
		lock.Lock()
		defer lock.Unlock()

		for {
			waitConn(server)
			server.SetWriteDeadline(time.Now().Add(IOTimeout))
			if _, err := data.WriteTo(server); err == nil {
				return
			}
			// le contexte n'est consulté qu'après un échec : un paquet sain
			// (ex. WORK_COMPLETE d'un job en cours) part même pendant l'arrêt
			if p.ctx.Err() != nil {
				return
			}
			reconnectLocked()
			wake()
		}
	})

	reconnect := func() {
		lock.Lock()
		reconnectLocked()
		lock.Unlock()
		wake()
	}

	return pe, reconnect
}

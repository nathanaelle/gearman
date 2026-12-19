package gearman // import "github.com/nathanaelle/gearman/v2"

import (
	"context"
	"log"
	"sync"
)

type (
	singleServer struct {
		pool
		configured bool
		jobs       map[string]Task
		ids        map[*task]string
		mQueue     chan Message
		reqQueue   []Task
		climutex   *sync.Mutex
		reply      PacketEmiter
	}
)

// SingleServerClient creates a new (Client)[#Client]
func SingleServerClient(ctx context.Context, debug *log.Logger) Client {
	c := new(singleServer)
	c.mQueue = make(chan Message, 10)
	c.jobs = make(map[string]Task)
	c.ids = make(map[*task]string)
	c.climutex = new(sync.Mutex)
	c.pool.newPool(ctx, c.mQueue)

	go clientLoop(c, debug)

	return c
}

func (c *singleServer) Receivers() (<-chan Message, context.Context) {
	return c.mQueue, c.ctx
}

func (c *singleServer) Close() error {
	return nil
}

//	Add a list of gearman server
func (c *singleServer) AddServers(servers ...Conn) {
	if c.configured || len(servers) == 0 {
		return
	}

	if len(servers) > 1 {
		servers = servers[0:1]
	}

	c.configured = true

	reply, _ := c.addServer(servers[0])
	c.reply = reply

	return
}

func (c *singleServer) Submit(req Task) Task {
	c.climutex.Lock()
	defer c.climutex.Unlock()

	// tâche liée à un contexte (NewTaskContext) : le client l'oublie dès
	// qu'elle est abandonnée ; déjà abandonnée, elle n'est pas envoyée
	if t, ok := req.(*task); ok && t.abandonable {
		if !t.setOnAbandon(func() { c.forget(t) }) {
			return req
		}
	}

	c.reqQueue = append(c.reqQueue, req)

	c.reply.Send(req.Packet())

	return req
}

func (c *singleServer) AssignTask(tid TaskID) {
	c.climutex.Lock()
	defer c.climutex.Unlock()

	req := c.reqQueue[0]
	c.reqQueue = c.reqQueue[1:]

	// abandonnée avant son JOB_CREATED : le job existe côté serveur mais plus
	// personne ne l'attend, ses réponses tomberont sur NilTask
	if _, abandoned := req.(*tombTask); abandoned {
		return
	}

	sTID := tid.String()
	c.jobs[sTID] = req
	if t, ok := req.(*task); ok && t.abandonable {
		c.ids[t] = sTID
	}
}

// forget retire du client une tâche abandonnée. En file d'attente d'un
// JOB_CREATED, elle est remplacée par une pierre tombale (la file se lit par
// position : la supprimer décalerait les identifiants de toutes les suivantes).
func (c *singleServer) forget(t *task) {
	c.climutex.Lock()
	defer c.climutex.Unlock()

	if sTID, ok := c.ids[t]; ok {
		delete(c.jobs, sTID)
		delete(c.ids, t)
		return
	}

	for i, queued := range c.reqQueue {
		if queued == Task(t) {
			c.reqQueue[i] = &tombTask{}
			return
		}
	}
}

func (c *singleServer) GetTask(tid TaskID) Task {
	c.climutex.Lock()
	defer c.climutex.Unlock()

	if res, ok := c.jobs[tid.String()]; ok {
		return res
	}
	return NilTask
}

func (c *singleServer) ExtractTask(tid TaskID) Task {
	c.climutex.Lock()
	defer c.climutex.Unlock()

	sTID := tid.String()
	if res, ok := c.jobs[sTID]; ok {
		delete(c.jobs, sTID)
		if t, ok := res.(*task); ok {
			delete(c.ids, t)
		}
		return res
	}
	return NilTask
}

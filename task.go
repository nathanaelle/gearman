package gearman // import "github.com/nathanaelle/gearman/v2"

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/nathanaelle/gearman/v2/protocol"
)

type (
	// Task describe a requested task by a Client
	Task interface {
		Handle(p protocol.Packet)
		Value() ([]byte, error)
		Reader() (io.Reader, error)
		Packet() protocol.Packet
		Done() <-chan struct{}
	}

	task struct {
		packet  protocol.Packet
		ctx     context.Context // fermé au règlement de la tâche : réponse OU abandon
		cancel  context.CancelFunc
		payload bytes.Buffer
		err     error
		statNum int
		statDen int

		// mu protège settled, abandoned, onAbandon et — jusqu'au règlement —
		// payload et err. Une fois settled, Handle n'écrit plus rien : les
		// lecteurs de payload/err (après <-ctx.Done()) n'ont donc pas de course.
		mu          sync.Mutex
		settled     bool
		abandoned   bool
		onAbandon   func()
		abandonable bool // lié à un contexte annulable (NewTaskContext)
	}

	// tombTask occupe dans la file des soumissions la place d'une tâche
	// abandonnée avant son JOB_CREATED : la réponse du serveur à cette
	// soumission arrivera quand même, et la file doit rester alignée.
	tombTask struct{ nullTask }

	nullTask struct{}

	echoTask struct {
		packet  protocol.Packet
		ctx     context.Context
		cancel  context.CancelFunc
		payload bytes.Buffer
		err     error
	}
)

// NilTask is a task with no task
var NilTask Task = &nullTask{}

// NewTask create a Task from a command string and a payload
func NewTask(cmd string, payload []byte) Task {
	return newSubmitTask(protocol.SubmitJob, cmd, payload)
}

// NewTaskContext create a Task from a command string and a payload, bound to
// ctx : once ctx is done before the server answered, the Task is settled and
// Value, Reader and Done return, Value and Reader with an error wrapping
// ctx.Err() (errors.Is(err, context.DeadlineExceeded) holds on a deadline).
//
// Submitted to a Client, an abandoned Task is forgotten by that Client : a late
// answer from the server is ignored. A Task whose ctx is already done is never
// sent. Abandoning does NOT cancel the job server side — gearman has no such
// request — so the job may still run. Data received before the abandon is
// kept and returned along with the error.
//
// A goroutine watches ctx while the Task is pending and ends on the first of
// answer or abandon. NewTaskContext panics on a nil ctx, like package context.
func NewTaskContext(ctx context.Context, cmd string, payload []byte) Task {
	if ctx == nil {
		panic("gearman: cannot create a task from a nil context")
	}
	r := newSubmitTask(protocol.SubmitJob, cmd, payload)
	r.bind(ctx)

	return r
}

func newSubmitTask(c protocol.Command, cmd string, payload []byte) *task {
	r := &task{
		packet: protocol.BuildPacket(c, protocol.Opacify([]byte(cmd)), protocol.Opacify([]byte{}), protocol.Opacify(payload)),
	}
	r.ctx, r.cancel = context.WithCancel(context.Background())

	return r
}

// bind lie la tâche à ctx : le règlement par abandon est déclenché par ctx.
func (r *task) bind(ctx context.Context) {
	done := ctx.Done()
	if done == nil { // contexte jamais annulé : rien à surveiller
		return
	}

	r.abandonable = true
	if err := ctx.Err(); err != nil { // déjà fini : abandon immédiat, sans goroutine
		r.abandon(err)
		return
	}

	go func() {
		select {
		case <-done:
			r.abandon(ctx.Err())
		case <-r.ctx.Done():
		}
	}()
}

// abandon règle la tâche en erreur si aucune réponse terminale n'est arrivée.
// Le hook du client est appelé HORS verrou : il prend le verrou du client, qui
// tient lui-même mu pendant setOnAbandon (ordre : client puis tâche).
func (r *task) abandon(cause error) {
	r.mu.Lock()
	if r.settled {
		r.mu.Unlock()
		return
	}
	r.settled, r.abandoned = true, true
	r.err = fmt.Errorf("gearman: task abandoned: %w", cause)
	hook := r.onAbandon
	r.mu.Unlock()

	r.cancel()
	if hook != nil {
		hook()
	}
}

// setOnAbandon enregistre le hook du client ; false si la tâche est déjà
// abandonnée (le hook ne serait jamais appelé : le client ne doit rien envoyer).
func (r *task) setOnAbandon(f func()) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.abandoned {
		return false
	}
	r.onAbandon = f
	return true
}

// NewTaskLow create a low priority Task from a command string and a payload
func NewTaskLow(cmd string, payload []byte) Task {
	return newSubmitTask(protocol.SubmitJobLow, cmd, payload)
}

// NewTaskHigh create a hig priority Task from a command string and a payload
func NewTaskHigh(cmd string, payload []byte) Task {
	return newSubmitTask(protocol.SubmitJobHigh, cmd, payload)
}

func (r *task) Done() <-chan struct{} {
	return r.ctx.Done()
}

func (r *task) Packet() protocol.Packet {
	return r.packet
}

func (r *task) Handle(p protocol.Packet) {
	r.mu.Lock()
	if r.settled { // abandonnée (ou déjà réglée) : réponse tardive ignorée
		r.mu.Unlock()
		return
	}

	settle := true
	switch p.Cmd() {
	case protocol.WorkComplete:
		r.payload.Write(p.At(1).Bytes())

	case protocol.WorkFail:
		r.err = ErrWorkFail

	case protocol.WorkException:
		r.err = &ExceptionError{p.At(1).Bytes()}

	case protocol.WorkData:
		r.payload.Write(p.At(1).Bytes())
		settle = false

	default: // WorkStatus, WorkWarning : TODO
		settle = false
	}
	r.settled = settle
	r.mu.Unlock()

	if settle {
		r.cancel()
	}
}

func (r *task) Value() ([]byte, error) {
	<-r.ctx.Done()

	return r.payload.Bytes(), r.err
}

func (r *task) Reader() (io.Reader, error) {
	<-r.ctx.Done()

	return bytes.NewReader(r.payload.Bytes()), r.err
}

func (nt *nullTask) Handle(_ protocol.Packet) {
}

func (nt *nullTask) Value() ([]byte, error) {
	return []byte{}, nil
}

func (nt *nullTask) Done() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (nt *nullTask) Packet() protocol.Packet {
	return protocol.PktEmptyEchoPacket
}

func (nt *nullTask) Reader() (io.Reader, error) {
	return bytes.NewReader([]byte{}), nil
}

// EchoTask returns a Task for an Echo Request
func EchoTask(payload []byte) Task {
	r := &echoTask{
		packet: protocol.BuildPacket(protocol.EchoReq, protocol.Opacify(payload)),
	}
	r.ctx, r.cancel = context.WithCancel(context.Background())

	return r
}

func (r *echoTask) Done() <-chan struct{} {
	return r.ctx.Done()
}

func (r *echoTask) Handle(p protocol.Packet) {
	switch p.Cmd() {
	case protocol.EchoRes:
		r.payload.Write(p.At(0).Bytes())
		r.cancel()

	default:
		r.err = &IncoherentError{protocol.EchoRes, p.Cmd()}
		r.cancel()
	}
}

func (r *echoTask) Value() ([]byte, error) {
	<-r.ctx.Done()

	return r.payload.Bytes(), r.err
}

func (r *echoTask) Packet() protocol.Packet {
	return r.packet
}

func (r *echoTask) Reader() (io.Reader, error) {
	<-r.ctx.Done()

	return bytes.NewReader(r.payload.Bytes()), r.err
}

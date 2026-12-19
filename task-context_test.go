package gearman // import "github.com/nathanaelle/gearman/v2"

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/nathanaelle/gearman/v2/protocol"
)

// Invariants d'une tâche liée à un context.Context (NewTaskContext) :
//   C1  ctx annulé/expiré ⇒ Value()/Reader() rendent la main avec une erreur
//       qui enveloppe ctx.Err()
//   C2  aucune goroutine ne survit à l'expiration
//   C3  la tâche expirée est retirée de l'état du client (file d'attente des
//       JOB_CREATED comme table des jobs) ; une réponse tardive est ignorée
//   C4  une tâche sans ctx garde le comportement historique
// Le worker muet est simulé par le faux serveur testConn : il n'écrit rien.

func submitPkt(fn, payload string) protocol.Packet {
	return protocol.BuildPacket(protocol.SubmitJob, protocol.Opacify([]byte(fn)), protocol.Opacify([]byte("")), protocol.Opacify([]byte(payload)))
}

func newCtxClient(t *testing.T) (*singleServer, *testConn) {
	t.Helper()
	end, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srv := connTest()
	t.Cleanup(func() { srv.Close() })
	cli := SingleServerClient(end, nil)
	cli.AddServers(srv)
	return cli.(*singleServer), srv
}

// valueWithin échoue (sans bloquer le test) si Value ne rend pas la main.
func valueWithin(t *testing.T, tk Task, d time.Duration) ([]byte, error) {
	t.Helper()
	type res struct {
		b   []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		b, err := tk.Value()
		ch <- res{b, err}
	}()
	select {
	case r := <-ch:
		return r.b, r.err
	case <-time.After(d):
		t.Fatalf("Value() n'a pas rendu la main en %v", d)
		return nil, nil
	}
}

func (c *singleServer) stateLens() (queue, jobs, ids int) {
	c.climutex.Lock()
	defer c.climutex.Unlock()
	return len(c.reqQueue), len(c.jobs), len(c.ids)
}

func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition jamais atteinte : %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTaskContext_C1_ExpiryReleasesValue(t *testing.T) {
	tests := []struct {
		name string
		mk   func() (context.Context, context.CancelFunc)
		want error
	}{
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 80*time.Millisecond)
		}, context.DeadlineExceeded},
		{"cancel", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(80*time.Millisecond, cancel)
			return ctx, cancel
		}, context.Canceled},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cli, srv := newCtxClient(t)
			ctx, cancel := tc.mk()
			defer cancel()

			r := cli.Submit(NewTaskContext(ctx, "slow", []byte("x")))
			validStep(t, srv.Received(), submitPkt("slow", "x"))
			srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte("H:lap:1"))))

			_, err := valueWithin(t, r, 2*time.Second)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Value() err = %v, want errors.Is %v", err, tc.want)
			}
			select {
			case <-r.Done():
			default:
				t.Fatal("Done() non fermé après Value()")
			}
			if _, err := r.Reader(); !errors.Is(err, tc.want) {
				t.Fatalf("Reader() err = %v, want errors.Is %v", err, tc.want)
			}
		})
	}
}

func TestTaskContext_C1_AlreadyExpiredIsNeverSent(t *testing.T) {
	cli, srv := newCtxClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r := cli.Submit(NewTaskContext(ctx, "dead", []byte("x")))
	if _, err := valueWithin(t, r, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want Canceled", err)
	}

	// le premier paquet vu par le serveur est celui de la tâche suivante
	cli.Submit(NewTask("alive", []byte("y")))
	validStep(t, srv.Received(), submitPkt("alive", "y"))
	if q, j, i := cli.stateLens(); q != 1 || j != 0 || i != 0 {
		t.Fatalf("état client queue=%d jobs=%d ids=%d, want 1/0/0", q, j, i)
	}
}

func TestTaskContext_C2_NoGoroutineSurvivesExpiry(t *testing.T) {
	cli, srv := newCtxClient(t)
	// échauffement : fixe les goroutines permanentes (boucles du pool/client)
	cli.Submit(NewTask("warm", nil))
	srv.Received()
	time.Sleep(50 * time.Millisecond)
	base := runtime.NumGoroutine()

	const n = 100
	tasks := make([]Task, n)
	for i := range tasks {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		tasks[i] = cli.Submit(NewTaskContext(ctx, "slow", nil))
	}
	for _, tk := range tasks {
		if _, err := valueWithin(t, tk, 5*time.Second); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
	}
	waitFor(t, fmt.Sprintf("goroutines revenues à %d (now %d)", base, runtime.NumGoroutine()), 3*time.Second, func() bool {
		return runtime.NumGoroutine() <= base
	})
}

func TestTaskContext_C3_ExpiredTaskLeavesClientState(t *testing.T) {
	t.Run("assignée puis expirée : retirée de jobs, réponse tardive ignorée", func(t *testing.T) {
		cli, srv := newCtxClient(t)
		const n = 200
		tasks := make([]Task, n)
		for i := range tasks {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			tasks[i] = cli.Submit(NewTaskContext(ctx, "slow", nil))
			srv.Received()
		}
		for i := 0; i < n; i++ {
			srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte(fmt.Sprintf("H:lap:%d", i)))))
		}
		for _, tk := range tasks {
			if _, err := valueWithin(t, tk, 5*time.Second); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err = %v", err)
			}
		}
		waitFor(t, "jobs et ids vidés", 3*time.Second, func() bool {
			q, j, i := cli.stateLens()
			return q == 0 && j == 0 && i == 0
		})

		// réponse tardive : ni panique, ni effet sur la tâche
		srv.Send(protocol.BuildPacket(protocol.WorkComplete, protocol.Opacify([]byte("H:lap:0")), protocol.Opacify([]byte("late"))))
		srv.Send(protocol.BuildPacket(protocol.WorkData, protocol.Opacify([]byte("H:lap:1")), protocol.Opacify([]byte("late"))))
		time.Sleep(50 * time.Millisecond)
		b, err := tasks[0].Value()
		if len(b) != 0 || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("après réponse tardive : %q, %v", b, err)
		}
	})

	t.Run("expirée avant JOB_CREATED : la file FIFO reste synchrone", func(t *testing.T) {
		cli, srv := newCtxClient(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		a := cli.Submit(NewTaskContext(ctx, "slow", []byte("a")))
		b := cli.Submit(NewTask("fast", []byte("b")))
		validStep(t, srv.Received(), submitPkt("slow", "a"))
		validStep(t, srv.Received(), submitPkt("fast", "b"))

		if _, err := valueWithin(t, a, 2*time.Second); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a.err = %v", err)
		}
		// le serveur répond aux deux soumissions, dans l'ordre : le job de a
		// existe côté serveur même si a a renoncé
		srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte("H:lap:A"))))
		srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte("H:lap:B"))))
		srv.Send(protocol.BuildPacket(protocol.WorkComplete, protocol.Opacify([]byte("H:lap:A")), protocol.Opacify([]byte("tardif"))))
		srv.Send(protocol.BuildPacket(protocol.WorkComplete, protocol.Opacify([]byte("H:lap:B")), protocol.Opacify([]byte("ok-b"))))

		if !validResult(t, []byte("ok-b"), nil)(valueWithinOK(t, b)) {
			return
		}
		if q, j, i := cli.stateLens(); q != 0 || j != 0 || i != 0 {
			t.Fatalf("état client queue=%d jobs=%d ids=%d, want 0/0/0", q, j, i)
		}
	})
}

func valueWithinOK(t *testing.T, tk Task) ([]byte, error) {
	t.Helper()
	return valueWithin(t, tk, 3*time.Second)
}

func TestTaskContext_C3_LateHandleIgnoredAfterExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	tk := NewTaskContext(ctx, "slow", nil)
	if _, err := valueWithin(t, tk, 2*time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	tk.Handle(protocol.BuildPacket(protocol.WorkData, protocol.Opacify([]byte("H:lap:1")), protocol.Opacify([]byte("late"))))
	tk.Handle(protocol.BuildPacket(protocol.WorkComplete, protocol.Opacify([]byte("H:lap:1")), protocol.Opacify([]byte("late"))))
	tk.Handle(protocol.BuildPacket(protocol.WorkFail, protocol.Opacify([]byte("H:lap:1"))))
	b, err := tk.Value()
	if len(b) != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Value() = %q, %v ; la réponse tardive a modifié la tâche", b, err)
	}
}

// Course complétion/expiration : sous -race, aucun résultat mixte (payload
// d'un succès + erreur de ctx) et aucune data race.
func TestTaskContext_RaceCompletionVsExpiry(t *testing.T) {
	for i := 0; i < 300; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i%5)*100*time.Microsecond)
		tk := NewTaskContext(ctx, "slow", nil)
		done := make(chan struct{})
		go func() {
			defer close(done)
			tk.Handle(protocol.BuildPacket(protocol.WorkData, protocol.Opacify([]byte("t")), protocol.Opacify([]byte("part"))))
			tk.Handle(protocol.BuildPacket(protocol.WorkComplete, protocol.Opacify([]byte("t")), protocol.Opacify([]byte("end"))))
		}()
		b, err := valueWithin(t, tk, 2*time.Second)
		<-done
		switch {
		case err == nil && string(b) == "partend":
		case errors.Is(err, context.DeadlineExceeded):
		default:
			t.Fatalf("itération %d : %q, %v", i, b, err)
		}
		cancel()
	}
}

func TestTaskContext_C4_PlainTaskUnchanged(t *testing.T) {
	cli, srv := newCtxClient(t)
	r := cli.Submit(NewTask("reverse", []byte("test")))
	validStep(t, srv.Received(), submitPkt("reverse", "test"))
	srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte("H:lap:1"))))

	// sans ctx : aucune borne, Value attend la réponse
	got := make(chan error, 1)
	go func() { _, err := r.Value(); got <- err }()
	select {
	case err := <-got:
		t.Fatalf("Value() a rendu la main sans réponse : %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	srv.Send(protocol.BuildPacket(protocol.WorkFail, protocol.Opacify([]byte("H:lap:1"))))
	if err := <-got; err != ErrWorkFail {
		t.Fatalf("err = %v, want ErrWorkFail (identité conservée)", err)
	}
	if q, j, i := cli.stateLens(); q != 0 || j != 0 || i != 0 {
		t.Fatalf("état client queue=%d jobs=%d ids=%d, want 0/0/0", q, j, i)
	}
}

func TestTaskContext_C4_ContextTaskCompletesNormally(t *testing.T) {
	cli, srv := newCtxClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r := cli.Submit(NewTaskContext(ctx, "reverse", []byte("test")))
	validStep(t, srv.Received(), submitPkt("reverse", "test"))
	srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte("H:lap:1"))))
	srv.Send(protocol.BuildPacket(protocol.WorkComplete, protocol.Opacify([]byte("H:lap:1")), protocol.Opacify([]byte("tset"))))
	if !validResult(t, []byte("tset"), nil)(valueWithinOK(t, r)) {
		return
	}
	waitFor(t, "ids vidé", time.Second, func() bool { _, _, i := cli.stateLens(); return i == 0 })

	// idem sur WORK_FAIL : erreur historique, pas l'erreur du ctx
	r = cli.Submit(NewTaskContext(ctx, "reverse", []byte("t2")))
	srv.Received()
	srv.Send(protocol.BuildPacket(protocol.JobCreated, protocol.Opacify([]byte("H:lap:2"))))
	srv.Send(protocol.BuildPacket(protocol.WorkFail, protocol.Opacify([]byte("H:lap:2"))))
	if _, err := valueWithinOK(t, r); err != ErrWorkFail {
		t.Fatalf("err = %v, want ErrWorkFail", err)
	}
}

func TestNewTaskContext_NilContextPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewTaskContext(nil, ...) doit paniquer comme la stdlib context")
		}
	}()
	//lint:ignore SA1012 test du contrat nil
	NewTaskContext(nil, "x", nil) //nolint:staticcheck
}

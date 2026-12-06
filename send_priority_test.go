package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"
)

func esperarEnCola(t *testing.T, l *sendPriorityLock, n int) {
	t.Helper()
	hasta := time.Now().Add(2 * time.Second)
	for time.Now().Before(hasta) {
		l.mu.Lock()
		got := len(l.queue)
		l.mu.Unlock()
		if got == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("no llegaron %d envíos a la cola", n)
}
func TestSendPriorityRevocacionAdelantaNormalDelMismoChat(t *testing.T) {
	var l sendPriorityLock
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.acquire(ctx, "ocupado", false); err != nil {
		t.Fatal(err)
	}
	salida := make(chan string, 4)
	lanzar := func(chat, id string, p bool, n int) {
		go func() {
			if err := l.acquire(ctx, chat, p); err != nil {
				salida <- "error"
				return
			}
			salida <- id
			l.release()
		}()
		esperarEnCola(t, &l, n)
	}
	lanzar("a", "normal-a", false, 1)
	lanzar("a", "urgente-a", true, 2)
	lanzar("b", "urgente-b", true, 3)
	lanzar("c", "normal-c", false, 4)
	l.release()
	for _, want := range []string{"urgente-a", "urgente-b", "normal-a", "normal-c"} {
		select {
		case got := <-salida:
			if got != want {
				t.Fatalf("got %s want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
func TestSendPriorityCancelaEspera(t *testing.T) {
	var l sendPriorityLock
	if err := l.acquire(context.Background(), "a", false); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	fin := make(chan error, 1)
	go func() { fin <- l.acquire(ctx, "b", true) }()
	esperarEnCola(t, &l, 1)
	cancel()
	select {
	case err := <-fin:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelación bloqueada")
	}
	l.release()
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := l.acquire(ctx2, "c", false); err != nil {
		t.Fatal(err)
	}
	l.release()
}
func TestSendPriorityEvitaInanicion(t *testing.T) {
	var l sendPriorityLock
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.acquire(ctx, "ocupado", false); err != nil {
		t.Fatal(err)
	}
	out := make(chan string, 10)
	go func() {
		if l.acquire(ctx, "normal", false) == nil {
			out <- "normal"
			l.release()
		}
	}()
	esperarEnCola(t, &l, 1)
	for i := 0; i < 9; i++ {
		go func() {
			if l.acquire(ctx, "urgente", true) == nil {
				out <- "urgente"
				l.release()
			}
		}()
		esperarEnCola(t, &l, i+2)
	}
	l.release()
	for i := 0; i < 10; i++ {
		want := "urgente"
		if i == 8 {
			want = "normal"
		}
		select {
		case got := <-out:
			if got != want {
				t.Fatalf("turno %d: %s != %s", i, got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestSendPriorityThreeClasses(t *testing.T) {
	var l sendPriorityLock
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.acquireClass(ctx, "busy", sendNormal); err != nil {
		t.Fatal(err)
	}
	out := make(chan string, 5)
	launch := func(id string, class sendClass, n int) {
		go func() {
			if err := l.acquireClass(ctx, "same", class); err != nil {
				out <- "error"
				return
			}
			out <- id
			l.release()
		}()
		esperarEnCola(t, &l, n)
	}
	launch("reaction1", sendReaction, 1)
	launch("normal1", sendNormal, 2)
	launch("reaction2", sendReaction, 3)
	launch("urgent", sendUrgent, 4)
	launch("normal2", sendNormal, 5)
	l.release()
	for _, want := range []string{"urgent", "normal1", "normal2", "reaction1", "reaction2"} {
		select {
		case got := <-out:
			if got != want {
				t.Fatalf("got %s want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
func TestSendPriorityReactionNotStarved(t *testing.T) {
	var l sendPriorityLock
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.acquireClass(ctx, "busy", sendNormal); err != nil {
		t.Fatal(err)
	}
	out := make(chan sendClass, 10)
	launch := func(class sendClass, n int) {
		go func() {
			if l.acquireClass(ctx, "same", class) == nil {
				out <- class
				l.release()
			}
		}()
		esperarEnCola(t, &l, n)
	}
	launch(sendReaction, 1)
	for i := 0; i < 9; i++ {
		launch(sendNormal, i+2)
	}
	l.release()
	for i := 0; i < 10; i++ {
		want := sendNormal
		if i == 8 {
			want = sendReaction
		}
		select {
		case got := <-out:
			if got != want {
				t.Fatalf("turno %d got %v want %v", i, got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestSendACKDoesNotBlockOtherChats(t *testing.T) {
	var l sendPriorityLock
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := l.acquireEligible(ctx, "a", sendNormal, true); err != nil {
		t.Fatal(err)
	}
	finish := l.releaseAwaitACK("a")
	defer finish()
	done := make(chan error, 1)
	go func() {
		err := l.acquireEligible(ctx, "a", sendNormal, true)
		if err == nil {
			l.release()
		}
		done <- err
	}()
	esperarEnCola(t, &l, 1)
	if err := l.acquireEligible(ctx, "b", sendNormal, true); err != nil {
		t.Fatal(err)
	}
	l.release()
	select {
	case err := <-done:
		t.Fatalf("same chat advanced before ACK: %v", err)
	default:
	}
	finish()
	finish()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSendACKBoundAndWake(t *testing.T) {
	var l sendPriorityLock
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var finishes []func()
	for i := 0; i < maxPendingSendACK; i++ {
		chat := string(rune('a' + i))
		if err := l.acquireEligible(ctx, chat, sendNormal, true); err != nil {
			t.Fatal(err)
		}
		finish := l.releaseAwaitACK(chat)
		finishes = append(finishes, finish)
		defer finish()
	}
	done := make(chan error, 1)
	go func() {
		err := l.acquireEligible(ctx, "extra", sendNormal, true)
		if err == nil {
			l.release()
		}
		done <- err
	}()
	esperarEnCola(t, &l, 1)
	// Non-pipelined legacy work keeps its existing access to the turn.
	if err := l.acquire(ctx, "retry", false); err != nil {
		t.Fatal(err)
	}
	l.release()
	select {
	case err := <-done:
		t.Fatalf("cap exceeded: %v", err)
	default:
	}
	finishes[0]()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSendACKCancellation(t *testing.T) {
	var l sendPriorityLock
	if err := l.acquireEligible(context.Background(), "a", sendNormal, true); err != nil {
		t.Fatal(err)
	}
	finish := l.releaseAwaitACK("a")
	defer finish()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		err := l.acquireEligible(ctx, "a", sendUrgent, true)
		if err == nil {
			l.release()
		}
		done <- err
	}()
	esperarEnCola(t, &l, 1)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	finish()
	if err := l.acquireEligible(context.Background(), "a", sendNormal, true); err != nil {
		t.Fatal(err)
	}
	l.release()
}

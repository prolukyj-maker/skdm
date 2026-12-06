package whatsmeow

import (
	waBinary "go.mau.fi/whatsmeow/binary"
	"testing"
)

func TestCancelResponseDoesNotCloseClaimedWaiter(t *testing.T) {
	cli := &Client{responseWaiters: make(map[string]chan<- *waBinary.Node)}
	ch := cli.waitResponse("id")
	cli.responseWaitersLock.Lock()
	claimed := cli.responseWaiters["id"]
	delete(cli.responseWaiters, "id")
	cli.responseWaitersLock.Unlock()
	// Model receiveResponse after it removes the entry but before delivery.
	cli.cancelResponse("id", ch)
	node := &waBinary.Node{Tag: "ack"}
	claimed <- node
	if got := <-ch; got != node {
		t.Fatal("claimed response lost")
	}
}

func TestCancelResponsePreservesNewWaiter(t *testing.T) {
	cli := &Client{responseWaiters: make(map[string]chan<- *waBinary.Node)}
	old := cli.waitResponse("id")
	next := cli.waitResponse("id")
	cli.cancelResponse("id", old)
	if cli.responseWaiters["id"] != next {
		t.Fatal("new waiter removed")
	}
	cli.cancelResponse("id", next)
	cli.cancelResponse("id", next)
	if _, ok := <-next; ok {
		t.Fatal("cancelled waiter not closed")
	}
}

package whatsmeow

func (cli *Client) runStoreWork(fn func()) bool {
	if !cli.storeWork.start() {
		return false
	}
	go func() { defer cli.storeWork.done(); fn() }()
	return true
}

// StopStoreWork is permanent for this Client. Only call on final disposal,
// not on temporary disconnect or reconnect. Cancel the session context too.
func (cli *Client) StopStoreWork() { cli.storeWork.seal() }
func (cli *Client) WaitStoreWork() { cli.storeWork.wait() }

// WithStoreWork tracks an externally scheduled task that may access the session
// database. It executes in the caller's worker and refuses admission after seal.
func (cli *Client) WithStoreWork(fn func()) bool {
	if !cli.storeWork.start() {
		return false
	}
	defer cli.storeWork.done()
	fn()
	return true
}

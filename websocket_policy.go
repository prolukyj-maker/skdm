package whatsmeow

// SetWhatsAppWebsocketPolicy changes the endpoint for future linked-device dials.
// The policy must be safe for concurrent reads and must not call socket methods.
func (cli *Client) SetWhatsAppWebsocketPolicy(policy func() string) {
	if policy == nil {
		cli.whatsappWebsocketPolicy.Store(nil)
		return
	}
	cli.whatsappWebsocketPolicy.Store(&policy)
}
func (cli *Client) DesiredWhatsAppWebsocketURL() string {
	if p := cli.whatsappWebsocketPolicy.Load(); p != nil {
		return (*p)()
	}
	return cli.WhatsAppWebsocketURL
}

// ConnectedWebsocketURL reports the actual endpoint of a live socket, not a desired setting.
func (cli *Client) ConnectedWebsocketURL() string {
	cli.socketLock.RLock()
	defer cli.socketLock.RUnlock()
	if cli.socket == nil || !cli.socket.IsConnected() {
		return ""
	}
	return cli.connectedWebsocketURL
}

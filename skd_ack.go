package whatsmeow

import (
	waBinary "go.mau.fi/whatsmeow/binary"
)

// Con skdConfirmAck puede no quedar ningún dispositivo por distribuir. Un nodo
// <participants/> vacío se omite, como hacen los clientes oficiales.
func quitarParticipantesVacios(node *waBinary.Node) {
	children := node.GetChildren()
	out := make([]waBinary.Node, 0, len(children))
	for _, c := range children {
		if c.Tag == "participants" && len(c.GetChildren()) == 0 {
			continue
		}
		out = append(out, c)
	}
	node.Content = out
}

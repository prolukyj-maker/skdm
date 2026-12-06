package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// ReportUser submits an account-level report to WhatsApp without attaching
// message content. A report ID confirms that the server accepted the report.
func (cli *Client) ReportUser(ctx context.Context, jid types.JID) (string, error) {
	jid = jid.ToNonAD()
	if jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
		return "", fmt.Errorf("invalid WhatsApp user for report: %s", jid)
	}
	// Individual report stanza and acknowledgement format:
	// https://github.com/7ucg/whatsapp-docs/blob/main/WA_REPORTING.md#51-user-type-20
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "spam",
		Type:      iqSet,
		To:        types.ServerJID,
		NoRetry:   true,
		Timeout:   32 * time.Second,
		Content: []waBinary.Node{{
			Tag: "spam_list",
			Attrs: waBinary.Attrs{
				"jid":       jid,
				"spam_flow": "chat",
			},
		}},
	})
	if err != nil {
		return "", err
	}
	report, ok := resp.GetOptionalChildByTag("report")
	if !ok {
		return "", &ElementMissingError{Tag: "report", In: "response to user report"}
	}
	id := report.AttrGetter().String("id")
	if id == "" {
		return "", errors.New("WhatsApp did not return a report ID")
	}
	return id, nil
}

package imap

import (
	"fmt"

	"github.com/emersion/go-sasl"
)

// XOAUTH2 is the SASL mechanism name Google (Gmail/Workspace) IMAP uses for
// OAuth 2.0 bearer-token authentication. go-sasl ships OAUTHBEARER but not
// XOAUTH2, which is the mechanism Gmail's IMAP endpoint advertises, so we
// implement the (tiny) client here.
const XOAUTH2 = "XOAUTH2"

// xoauth2Client implements sasl.Client for Google's XOAUTH2 mechanism.
type xoauth2Client struct {
	username    string
	accessToken string
}

// NewXOAUTH2Client returns a sasl.Client that authenticates as username using
// the given OAuth 2.0 access token. Pass it to client.Authenticate(). The
// initial response carries the credentials; if the server rejects the token
// it replies with a base64 JSON error challenge, to which the client must
// answer with an empty response (per Google's XOAUTH2 spec) before the server
// sends the final tagged NO/BAD.
func NewXOAUTH2Client(username, accessToken string) sasl.Client {
	return &xoauth2Client{username: username, accessToken: accessToken}
}

// Start returns the XOAUTH2 initial client response:
//
//	"user=" {username} ^A "auth=Bearer " {token} ^A ^A      (^A = 0x01)
func (a *xoauth2Client) Start() (mech string, ir []byte, err error) {
	if a.username == "" || a.accessToken == "" {
		return "", nil, fmt.Errorf("xoauth2: username and access token are required")
	}
	ir = []byte("user=" + a.username + "\x01auth=Bearer " + a.accessToken + "\x01\x01")
	return XOAUTH2, ir, nil
}

// Next handles the server's error challenge. Reaching here means the token was
// rejected; the server sent a base64 JSON error blob and expects an empty
// response so it can complete the exchange with a proper failure status.
func (a *xoauth2Client) Next(challenge []byte) (response []byte, err error) {
	return []byte{}, nil
}

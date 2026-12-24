package imap

import (
	"fmt"
	"strings"

	"emailroom/internal/shared/constants"
)

// ProviderConfig holds the IMAP server address for a mail provider.
type ProviderConfig struct {
	Host string
	Port int
}

// Addr returns the host:port string for dialing.
func (p ProviderConfig) Addr() string {
	return fmt.Sprintf("%s:%d", p.Host, p.Port)
}

var providerConfigs = map[string]ProviderConfig{
	constants.ProviderGmail: {
		Host: "imap.gmail.com",
		Port: constants.IMAPTLSPort,
	},
	constants.ProviderYahoo: {
		Host: "imap.mail.yahoo.com",
		Port: constants.IMAPTLSPort,
	},
	constants.ProviderOutlook: {
		Host: "outlook.office365.com",
		Port: constants.IMAPTLSPort,
	},
}

// GetProviderConfig returns the IMAP config for the named provider.
func GetProviderConfig(provider string) (ProviderConfig, bool) {
	cfg, ok := providerConfigs[provider]
	return cfg, ok
}

// ResolveAuthMethod decides how an IMAP account (e.g. Gmail/Workspace)
// authenticates, based on which credential the account list sent:
//   - access token present  -> XOAUTH2 (OAuth)
//   - no token, password    -> password (app password)
//
// A Google account may be provisioned either way, so the token's presence is
// the signal. If the account list sends BOTH a token and a password, the token wins — OAuth
// is preferred and the password is ignored.
//
// This is the single seam between "infer OAuth from token presence" and a
// future explicit contract: if the account list starts tagging Gmail-OAuth accounts
// with a dedicated integrationType, change the decision here.
func ResolveAuthMethod(integrationType, accessToken string) string {
	if integrationType == constants.IntegrationIMAP && accessToken != "" {
		return constants.AuthMethodXOAUTH2
	}
	return constants.AuthMethodPassword
}

var hostKeywordToProvider = []struct {
	keyword  string
	provider string
}{
	{"gmail", constants.ProviderGmail},
	{"yahoo", constants.ProviderYahoo},
	{"office365", constants.ProviderOutlook},
}

// ResolveProvider returns the provider name from emailProvider, falling back
// to substring-matching the serverHost against gmail/yahoo/office365.
func ResolveProvider(emailProvider, serverHost string) string {
	if emailProvider != "" {
		if _, ok := providerConfigs[emailProvider]; ok {
			return emailProvider
		}
	}
	host := strings.ToLower(serverHost)
	for _, kw := range hostKeywordToProvider {
		if strings.Contains(host, kw.keyword) {
			return kw.provider
		}
	}
	return emailProvider
}

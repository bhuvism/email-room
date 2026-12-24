package imap

import (
	"regexp"
	"sort"
	"strings"

	"emailroom/internal/shared/models"
)

// Default keyword sets used when the IMAPConfiguration has empty values.
// Tuneable per-tenant via Mongo without redeploy.
var (
	defaultStrongKeywords = []string{
		"one-time password", "one time password", "otp",
		"verification code", "security code", "authentication code",
		"login code", "access code", "passcode",
		"2fa", "mfa", "two-factor", "two factor",
	}
	defaultMediumKeywords = []string{
		"code", "verify", "verification", "authenticate", "pin",
	}
	defaultSenderHints = []string{
		"noreply@", "no-reply@", "support@", "security@",
		"auth@", "accounts@",
	}
)

// stripHTMLTags removes HTML tags from a string for plaintext extraction.
var stripTagsRegex = regexp.MustCompile(`<[^>]*>`)

func stripHTMLTags(s string) string {
	return stripTagsRegex.ReplaceAllString(s, " ")
}

var noisePrefixRegex = regexp.MustCompile(`(?i)(₹|rs\.?|inr|usd|\$|#|ref:?|order|invoice|inv\.?|bill|receipt|txn|transaction|amount|amt\.?|total)\s*$`)

var calendarBodyMarkers = []string{
	"BEGIN:VCALENDAR",
	"BEGIN:VEVENT",
	"X-GOOGLE-CONFERENCE",
	"METHOD:REQUEST",
	"METHOD:CANCEL",
	"Microsoft Teams meeting",
	"Microsoft Teams Meeting",
	"Join with Google Meet",
}

var calendarSubjectPrefix = regexp.MustCompile(`(?i)^(re:\s*|fwd:\s*|fw:\s*)*(invitation|invite|cancelled|updated invitation|accepted|declined|tentative):\s`)

// isCalendarInvite returns true when the email is a calendar invitation —
// OTP classification must be skipped for these.
func isCalendarInvite(subject, bodyHTML, bodyPlain string) bool {
	combined := bodyPlain
	if bodyHTML != "" {
		combined += " " + bodyHTML
	}
	for _, marker := range calendarBodyMarkers {
		if strings.Contains(combined, marker) {
			return true
		}
	}
	if calendarSubjectPrefix.MatchString(subject) {
		return true
	}
	return false
}

// OTPClassifier scores emails against a keyword taxonomy and extracts
// candidate OTP codes by proximity to keywords. Classification requires at
// least one strong keyword in the subject; word-boundary matching prevents
// substrings like "code" inside "Coderight" from triggering false positives.
type OTPClassifier struct {
	strongKeywordsRe []*regexp.Regexp
	mediumKeywordsRe []*regexp.Regexp
	strongKeywords   []string
	mediumKeywords   []string
	senderHints      []string
	threshold        int
	codeMinLen       int
	codeMaxLen       int
	candidateRe      *regexp.Regexp
}

func compileKeywordPatterns(keywords []string) []*regexp.Regexp {
	out := make([]*regexp.Regexp, 0, len(keywords))
	for _, kw := range keywords {
		if kw == "" {
			continue
		}
		pattern := `(?i)\b` + regexp.QuoteMeta(kw) + `\b`
		re, err := regexp.Compile(pattern)
		if err != nil {
			continue
		}
		out = append(out, re)
	}
	return out
}

// NewOTPClassifier builds a classifier from the IMAP configuration.
// Falls back to sensible defaults for any unset fields.
func NewOTPClassifier(cfg *models.IMAPConfiguration) *OTPClassifier {
	c := &OTPClassifier{
		strongKeywords: lowerAll(cfg.OTPKeywordsStrong),
		mediumKeywords: lowerAll(cfg.OTPKeywordsMedium),
		senderHints:    lowerAll(cfg.OTPSenderHints),
		threshold:      cfg.OTPScoreThreshold,
		codeMinLen:     cfg.OTPCodeMinLen,
		codeMaxLen:     cfg.OTPCodeMaxLen,
	}
	if len(c.strongKeywords) == 0 {
		c.strongKeywords = defaultStrongKeywords
	}
	if len(c.mediumKeywords) == 0 {
		c.mediumKeywords = defaultMediumKeywords
	}
	if len(c.senderHints) == 0 {
		c.senderHints = defaultSenderHints
	}
	if c.threshold <= 0 {
		c.threshold = 3
	}
	if c.codeMinLen <= 0 {
		c.codeMinLen = 4
	}
	if c.codeMaxLen <= 0 {
		c.codeMaxLen = 8
	}

	c.strongKeywordsRe = compileKeywordPatterns(c.strongKeywords)
	c.mediumKeywordsRe = compileKeywordPatterns(c.mediumKeywords)

	pattern := cfg.OTPCodePattern
	if pattern == "" {
		pattern = "[A-Z0-9]"
	}
	c.candidateRe = regexp.MustCompile(`\b` + pattern + `{` +
		itoa(c.codeMinLen) + `,` + itoa(c.codeMaxLen) + `}\b`)
	return c
}

func lowerAll(in []string) []string {
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = strings.ToLower(s)
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	digits := []byte{}
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}

// Classify returns (isOTP, extractedValue). Requires a strong keyword in the
// subject and a total score meeting the configured threshold.
func (c *OTPClassifier) Classify(subject, sender, bodyHTML, bodyPlain string) (bool, string) {
	if isCalendarInvite(subject, bodyHTML, bodyPlain) {
		return false, ""
	}

	score, strongInSubject := c.score(subject, sender, bodyHTML, bodyPlain)
	if !strongInSubject || score < c.threshold {
		return false, ""
	}

	if otp := c.extract(bodyPlain); otp != "" {
		return true, otp
	}
	if bodyHTML != "" {
		stripped := stripHTMLTags(bodyHTML)
		if otp := c.extract(stripped); otp != "" {
			return true, otp
		}
	}
	return true, ""
}

func (c *OTPClassifier) score(subject, sender, bodyHTML, bodyPlain string) (int, bool) {
	bodyText := bodyPlain
	if bodyHTML != "" {
		bodyText += " " + stripHTMLTags(bodyHTML)
	}

	score := 0
	strongInSubject := false

	for _, re := range c.strongKeywordsRe {
		if re.MatchString(subject) {
			score += 6
			strongInSubject = true
		}
		if re.MatchString(bodyText) {
			score += 3
		}
	}
	for _, re := range c.mediumKeywordsRe {
		if re.MatchString(subject) {
			score += 2
		}
		if re.MatchString(bodyText) {
			score++
		}
	}
	snd := strings.ToLower(sender)
	for _, hint := range c.senderHints {
		if strings.Contains(snd, hint) {
			score++
			break
		}
	}
	return score, strongInSubject
}

type candidate struct {
	value string
	pos   int
}

func (c *OTPClassifier) extract(text string) string {
	if text == "" {
		return ""
	}

	keywordPositions := findKeywordPositions(text, c.strongKeywordsRe)
	if len(keywordPositions) == 0 {
		keywordPositions = findKeywordPositions(text, c.mediumKeywordsRe)
	}
	if len(keywordPositions) == 0 {
		return ""
	}

	matches := c.candidateRe.FindAllStringIndex(text, -1)
	candidates := make([]candidate, 0, len(matches))
	for _, m := range matches {
		val := text[m[0]:m[1]]
		if c.isNoise(text, m[0], val) {
			continue
		}
		candidates = append(candidates, candidate{value: val, pos: m[0]})
	}
	if len(candidates) == 0 {
		return ""
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].pos < candidates[j].pos
	})

	bestIdx := -1
	bestDist := -1
	for i, cand := range candidates {
		minDist := -1
		for _, kp := range keywordPositions {
			d := cand.pos - kp
			if d < 0 {
				d = -d
			}
			if minDist == -1 || d < minDist {
				minDist = d
			}
		}
		if bestIdx == -1 || minDist < bestDist {
			bestDist = minDist
			bestIdx = i
		}
	}
	if bestIdx == -1 {
		return ""
	}
	return candidates[bestIdx].value
}

func findKeywordPositions(text string, regexes []*regexp.Regexp) []int {
	var positions []int
	for _, re := range regexes {
		for _, m := range re.FindAllStringIndex(text, -1) {
			positions = append(positions, m[0])
		}
	}
	sort.Ints(positions)
	return positions
}

// isNoise rejects candidates that look like years, currency amounts,
// invoice numbers, or phone numbers — not OTPs.
func (c *OTPClassifier) isNoise(text string, pos int, val string) bool {
	if len(val) == 4 && isAllDigits(val) {
		if val >= "1900" && val <= "2099" {
			return true
		}
	}

	start := pos - 20
	if start < 0 {
		start = 0
	}
	prefix := text[start:pos]
	if noisePrefixRegex.MatchString(prefix) {
		return true
	}

	if isAllDigits(val) {
		extStart := pos - 5
		if extStart < 0 {
			extStart = 0
		}
		extEnd := pos + len(val) + 5
		if extEnd > len(text) {
			extEnd = len(text)
		}
		surrounding := text[extStart:extEnd]
		digitRun := 0
		maxRun := 0
		for _, r := range surrounding {
			if r >= '0' && r <= '9' {
				digitRun++
				if digitRun > maxRun {
					maxRun = digitRun
				}
			} else {
				digitRun = 0
			}
		}
		if maxRun >= 10 {
			return true
		}
	}

	return false
}

func isAllDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}

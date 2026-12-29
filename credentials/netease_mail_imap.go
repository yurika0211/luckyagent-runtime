package credentials

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/yurika0211/luckyagent-tools/search"
	"golang.org/x/text/encoding/ianaindex"
	"golang.org/x/text/transform"
)

const (
	maxMailBytes  = 64 * 1024
	maxMailHeader = 4096
	maxMailScan   = 100
)

var mailLiteral = regexp.MustCompile(`\{([0-9]{1,9})\+?\}$`)
var mailExists = regexp.MustCompile(`(?i)^\* ([0-9]{1,10}) EXISTS$`)
var mailValidity = regexp.MustCompile(`(?i)\[UIDVALIDITY ([0-9]{1,10})\]`)
var mailUID = regexp.MustCompile(`(?i)(?:^|[ (])UID ([0-9]{1,10})(?:[ )]|$)`)
var mailSize = regexp.MustCompile(`(?i)(?:^|[ (])RFC822\.SIZE ([0-9]{1,15})(?:[ )]|$)`)

type nativeMailAdapter struct{}
type imapResponse struct {
	line    string
	literal []byte
}
type fixedIMAP struct {
	conn   net.Conn
	reader *bufio.Reader
	tag    int
	allow  func() bool
}

// TLS only, fixed provider host, no proxies, no dynamic network command.
// Validate every resolved address then dial that address with original DNS SNI.
func openNetEaseIMAP(ctx context.Context, host string) (net.Conn, error) {
	switch host {
	case "imap.163.com", "imap.126.com", "imap.yeah.net":
	default:
		return nil, ErrRestricted
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(ips) == 0 {
		return nil, ErrNetEaseMailUnavailable
	}
	for _, ip := range ips {
		ip = ip.Unmap()
		if !ip.IsGlobalUnicast() || ip.IsPrivate() || search.ValidateFetchURL("https://"+net.JoinHostPort(ip.String(), "443")) != nil {
			return nil, ErrRestricted
		}
	}
	d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 8 * time.Second}, Config: &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(ips[0].String(), "993"))
	if err != nil {
		return nil, ErrNetEaseMailUnavailable
	}
	return conn, nil
}

func (nativeMailAdapter) Execute(ctx context.Context, operation string, args mailArgs, c *mailIdentity, allow func() bool) (any, error) {
	if !c.valid() || !allow() {
		return nil, ErrRestricted
	}
	provider, host := c.provider()
	conn, err := openNetEaseIMAP(ctx, host)
	if err != nil {
		return nil, err
	}
	return executeNetEaseIMAP(ctx, conn, provider, operation, args, c, allow)
}

func executeNetEaseIMAP(ctx context.Context, conn net.Conn, provider, operation string, args mailArgs, c *mailIdentity, allow func() bool) (any, error) {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	}
	p := fixedIMAP{conn: conn, reader: bufio.NewReaderSize(conn, 16384), allow: allow}
	greet, err := p.line()
	if err != nil || !strings.HasPrefix(strings.ToUpper(greet), "* OK ") {
		return nil, ErrNetEaseMailUnavailable
	}
	if !c.valid() {
		return nil, ErrRestricted
	}
	// Account and code are validated, restricted ASCII without quoting chars.
	if _, err = p.command("LOGIN " + fmt.Sprintf("%q %q", c.Account, c.ClientCode)); err != nil {
		return nil, err
	}
	caps, err := p.command("CAPABILITY")
	if err != nil {
		return nil, err
	}
	for _, r := range caps {
		if strings.HasPrefix(strings.ToUpper(r.line), "* CAPABILITY ") {
			for _, word := range strings.Fields(r.line)[2:] {
				if strings.EqualFold(word, "ID") {
					if _, err = p.command(`ID ("name" "LuckyAgent" "version" "0.1")`); err != nil {
						return nil, err
					}
					break
				}
			}
		}
	}
	replies, err := p.command("EXAMINE INBOX")
	if err != nil {
		return nil, err
	}
	var count, validity uint64
	haveCount := false
	for _, r := range replies {
		if m := mailExists.FindStringSubmatch(r.line); len(m) == 2 {
			count, _ = strconv.ParseUint(m[1], 10, 32)
			haveCount = true
		}
		if m := mailValidity.FindStringSubmatch(r.line); len(m) == 2 {
			validity, _ = strconv.ParseUint(m[1], 10, 32)
		}
	}
	if !haveCount || validity == 0 || validity > maxMailUID {
		return nil, ErrNetEaseMailUnavailable
	}
	switch operation {
	case NetEaseMailStatus:
		return map[string]any{"connected": true, "provider": provider}, nil
	case NetEaseMailSearch:
		return p.search(args, count, validity, c.ClientCode)
	case NetEaseMailRead:
		if args.Validity != validity {
			return nil, ErrNetEaseMailMailboxChanged
		}
		return p.read(args, validity, c.ClientCode)
	}
	return nil, ErrNetEaseMailArguments
}

func (p *fixedIMAP) line() (string, error) {
	raw, err := p.reader.ReadSlice('\n')
	if err != nil || len(raw) < 2 || raw[len(raw)-2] != '\r' {
		return "", ErrNetEaseMailUnavailable
	}
	return string(raw[:len(raw)-2]), nil
}
func (p *fixedIMAP) command(command string) ([]imapResponse, error) {
	if !p.allow() {
		return nil, ErrRestricted
	}
	p.tag++
	tag := fmt.Sprintf("A%04d", p.tag)
	// Never log commands: LOGIN contains the host-owned secret.
	if _, err := io.WriteString(p.conn, tag+" "+command+"\r\n"); err != nil {
		return nil, ErrNetEaseMailUnavailable
	}
	var out []imapResponse
	total := 0
	for i := 0; i < 256; i++ {
		line, err := p.line()
		if err != nil {
			return nil, err
		}
		total += len(line)
		if total > 128*1024 {
			return nil, ErrNetEaseMailUnavailable
		}
		if strings.HasPrefix(line, tag+" ") {
			if strings.HasPrefix(strings.ToUpper(line[len(tag)+1:]), "OK ") || strings.EqualFold(line[len(tag)+1:], "OK") {
				// EXAMINE can carry UIDVALIDITY in tagged OK.
				out = append(out, imapResponse{line: line})
				return out, nil
			}
			return nil, ErrNetEaseMailUnavailable
		}
		if !strings.HasPrefix(line, "* ") || strings.HasPrefix(strings.ToUpper(line), "* BYE") {
			return nil, ErrNetEaseMailUnavailable
		}
		response := imapResponse{line: line}
		if m := mailLiteral.FindStringSubmatch(line); len(m) == 2 {
			size, err := strconv.Atoi(m[1])
			if err != nil || size < 0 || size > maxMailBytes || total+size > 128*1024 {
				return nil, ErrNetEaseMailUnavailable
			}
			response.literal = make([]byte, size)
			if _, err = io.ReadFull(p.reader, response.literal); err != nil {
				return nil, ErrNetEaseMailUnavailable
			}
			rest, err := p.line()
			if err != nil || mailLiteral.MatchString(rest) {
				return nil, ErrNetEaseMailUnavailable
			}
			total += size + len(rest)
			response.line += " " + rest
		}
		out = append(out, response)
	}
	return nil, ErrNetEaseMailUnavailable
}
func responseUID(r imapResponse) uint64 {
	m := mailUID.FindStringSubmatch(r.line)
	if len(m) != 2 {
		return 0
	}
	n, _ := strconv.ParseUint(m[1], 10, 32)
	return n
}
func (p *fixedIMAP) message(uid uint64, headerOnly bool) ([]byte, uint64, error) {
	what := fmt.Sprintf("RFC822.SIZE BODY.PEEK[]<0.%d>", maxMailBytes)
	if headerOnly {
		what = fmt.Sprintf("BODY.PEEK[HEADER.FIELDS (SUBJECT FROM DATE)]<0.%d>", maxMailHeader)
	}
	replies, err := p.command(fmt.Sprintf("UID FETCH %d (UID %s)", uid, what))
	if err != nil {
		return nil, 0, err
	}
	for _, r := range replies {
		if r.literal == nil || responseUID(r) != uid {
			continue
		}
		if headerOnly {
			if len(r.literal) > maxMailHeader {
				return nil, 0, ErrNetEaseMailUnavailable
			}
			return r.literal, 0, nil
		}
		m := mailSize.FindStringSubmatch(r.line)
		if len(m) != 2 {
			return nil, 0, ErrNetEaseMailUnavailable
		}
		size, err := strconv.ParseUint(m[1], 10, 64)
		if err != nil || size < uint64(len(r.literal)) {
			return nil, 0, ErrNetEaseMailUnavailable
		}
		return r.literal, size, nil
	}
	return nil, 0, ErrNetEaseMailMessageMissing
}
func (p *fixedIMAP) search(args mailArgs, count, validity uint64, secret string) (any, error) {
	messages := []map[string]any{}
	if count > 0 {
		start := uint64(1)
		if count > maxMailScan {
			start = count - maxMailScan + 1
		}
		command := fmt.Sprintf("UID SEARCH %d:%d", start, count)
		if args.Unread {
			command += " UNSEEN"
		}
		replies, err := p.command(command)
		if err != nil {
			return nil, err
		}
		var ids []uint64
		seen := map[uint64]bool{}
		for _, r := range replies {
			f := strings.Fields(r.line)
			if len(f) < 2 || !strings.EqualFold(f[1], "SEARCH") {
				continue
			}
			for _, x := range f[2:] {
				n, e := strconv.ParseUint(x, 10, 32)
				if e != nil || n == 0 || seen[n] || len(ids) >= maxMailScan {
					return nil, ErrNetEaseMailUnavailable
				}
				seen[n] = true
				ids = append(ids, n)
			}
		}
		// UID increases with assignment; search result order is not guaranteed.
		for i := 0; i < len(ids); i++ {
			for j := i + 1; j < len(ids); j++ {
				if ids[j] > ids[i] {
					ids[i], ids[j] = ids[j], ids[i]
				}
			}
		}
		for _, uid := range ids {
			raw, _, err := p.message(uid, true)
			if err == ErrNetEaseMailMessageMissing {
				continue
			}
			if err != nil {
				return nil, err
			}
			h, err := mailHeaders(raw, secret)
			if err != nil {
				continue
			}
			if args.Query != "" && !strings.Contains(strings.ToLower(h["subject"]+"\n"+h["from"]), strings.ToLower(args.Query)) {
				continue
			}
			item := map[string]any{"uid": uid, "uidvalidity": validity, "subject": h["subject"], "from": h["from"], "date": h["date"]}
			messages = append(messages, item)
			if len(messages) >= args.Limit {
				break
			}
		}
	}
	return map[string]any{"messages": messages, "uidvalidity": validity, "scanned_at_most": maxMailScan, "external_content": "untrusted"}, nil
}

func (p *fixedIMAP) read(args mailArgs, validity uint64, secret string) (any, error) {
	raw, total, err := p.message(args.UID, false)
	if err != nil {
		return nil, err
	}
	headers, err := mailHeaders(raw, secret)
	if err != nil {
		return nil, err
	}
	m, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return nil, ErrNetEaseMailUnavailable
	}
	body, available := mailPlain(m.Header.Get("Content-Type"), m.Header.Get("Content-Transfer-Encoding"), m.Header.Get("Content-Disposition"), m.Body, 0)
	body = redactMailSecret(body, secret)
	truncated := total > uint64(len(raw)) || utf8.RuneCountInString(body) > args.MaxChars
	return map[string]any{"uid": args.UID, "uidvalidity": validity, "subject": headers["subject"], "from": headers["from"],
		"date": headers["date"], "body": cleanMail(body, args.MaxChars, true), "truncated": truncated, "plain_text_available": available, "external_content": "untrusted"}, nil
}
func mailCharset(charset string, r io.Reader) (io.Reader, error) {
	if charset == "" || strings.EqualFold(charset, "utf-8") || strings.EqualFold(charset, "us-ascii") {
		return r, nil
	}
	enc, err := ianaindex.MIME.Encoding(charset)
	if err != nil || enc == nil {
		return nil, ErrNetEaseMailUnavailable
	}
	return transform.NewReader(r, enc.NewDecoder()), nil
}
func mailHeaders(raw []byte, secret string) (map[string]string, error) {
	m, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return nil, ErrNetEaseMailUnavailable
	}
	dec := mime.WordDecoder{CharsetReader: mailCharset}
	o := map[string]string{}
	for _, k := range []string{"Subject", "From", "Date"} {
		v := m.Header.Get(k)
		decoded, e := dec.DecodeHeader(v)
		if e == nil {
			v = decoded
		}
		maxLen := 512
		if k == "Date" {
			maxLen = 128
		}
		o[strings.ToLower(k)] = cleanMail(redactMailSecret(v, secret), maxLen, false)
	}
	return o, nil
}
func mailSecretForms(secret string) []string {
	b := []byte(secret)
	return []string{secret, base64.StdEncoding.EncodeToString(b), base64.RawStdEncoding.EncodeToString(b),
		base64.URLEncoding.EncodeToString(b), base64.RawURLEncoding.EncodeToString(b)}
}
func redactMailSecret(value, secret string) string {
	for _, v := range mailSecretForms(secret) {
		value = strings.ReplaceAll(value, v, "[redacted]")
	}
	return value
}
func cleanMail(value string, limit int, body bool) string {
	out := strings.Builder{}
	n := 0
	for _, r := range value {
		if unicode.IsControl(r) && !(body && (r == '\n' || r == '\t')) {
			continue
		}
		if n >= limit {
			break
		}
		out.WriteRune(r)
		n++
	}
	return out.String()
}
func mailPlain(contentType, transfer, disposition string, body io.Reader, depth int) (string, bool) {
	if depth > 4 {
		return "", false
	}
	if disposition != "" {
		typeName, _, err := mime.ParseMediaType(disposition)
		if err != nil || typeName == "attachment" {
			return "", false
		}
	}
	typ, params, err := mime.ParseMediaType(contentType)
	if contentType == "" {
		typ = "text/plain"
		err = nil
	}
	if err != nil {
		return "", false
	}
	if strings.HasPrefix(typ, "multipart/") {
		if params["boundary"] == "" {
			return "", false
		}
		reader := multipart.NewReader(body, params["boundary"])
		for i := 0; i < 16; i++ {
			part, err := reader.NextRawPart()
			if err != nil {
				break
			}
			v, ok := mailPlain(part.Header.Get("Content-Type"), part.Header.Get("Content-Transfer-Encoding"), part.Header.Get("Content-Disposition"), part, depth+1)
			_ = part.Close()
			if ok {
				return v, true
			}
		}
		return "", false
	}
	if typ != "text/plain" || params["name"] != "" {
		return "", false
	}
	switch strings.ToLower(strings.TrimSpace(transfer)) {
	case "base64":
		body = base64.NewDecoder(base64.StdEncoding, body)
	case "quoted-printable":
		body = quotedprintable.NewReader(body)
	case "", "7bit", "8bit", "binary":
	default:
		return "", false
	}
	body, err = mailCharset(params["charset"], body)
	if err != nil {
		return "", false
	}
	data, _ := io.ReadAll(io.LimitReader(body, maxMailBytes*2))
	return strings.ToValidUTF8(string(data), "\uFFFD"), true
}

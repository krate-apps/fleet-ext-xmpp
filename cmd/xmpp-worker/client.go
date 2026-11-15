package main

import (
	"bufio"
	"crypto/tls"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// sendXMPP delivers one chat message using a minimal XMPP client (STARTTLS + SASL PLAIN).
func sendXMPP(host string, port int, useTLS bool, jid, password, to, body string) error {
	user, domain, err := splitJID(jid)
	if err != nil {
		return err
	}
	if strings.TrimSpace(host) == "" {
		host = domain
	}
	if port <= 0 {
		port = 5222
	}
	addr := fmt.Sprintf("%s:%d", host, port)
	conn, err := net.DialTimeout("tcp", addr, 15*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))

	if useTLS {
		tlsConn := tls.Client(conn, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
		if err := tlsConn.Handshake(); err != nil {
			return fmt.Errorf("tls: %w", err)
		}
		conn = tlsConn
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	}

	br := bufio.NewReader(conn)
	if err := writeStreamOpen(conn, domain); err != nil {
		return err
	}
	if _, err := readUntilFeatures(br); err != nil {
		return err
	}

	if !useTLS {
		if _, err := io.WriteString(conn, `<starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>`); err != nil {
			return err
		}
		proceed, err := readElement(br)
		if err != nil {
			return err
		}
		if !strings.Contains(proceed, "proceed") {
			return fmt.Errorf("starttls refused")
		}
		tlsConn := tls.Client(conn, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
		if err := tlsConn.Handshake(); err != nil {
			return fmt.Errorf("starttls handshake: %w", err)
		}
		conn = tlsConn
		br = bufio.NewReader(conn)
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
		if err := writeStreamOpen(conn, domain); err != nil {
			return err
		}
		if _, err := readUntilFeatures(br); err != nil {
			return err
		}
	}

	auth := base64.StdEncoding.EncodeToString([]byte("\x00" + user + "\x00" + password))
	authXML := fmt.Sprintf(`<auth xmlns='urn:ietf:params:xml:ns:xmpp-sasl' mechanism='PLAIN'>%s</auth>`, auth)
	if _, err := io.WriteString(conn, authXML); err != nil {
		return err
	}
	authResp, err := readElement(br)
	if err != nil {
		return err
	}
	if !strings.Contains(authResp, "success") {
		return fmt.Errorf("sasl failed: %s", truncate(authResp, 120))
	}

	if err := writeStreamOpen(conn, domain); err != nil {
		return err
	}
	if _, err := readUntilFeatures(br); err != nil {
		return err
	}

	resource := "fleet"
	bindIQ := fmt.Sprintf(`<iq type='set' id='bind1'><bind xmlns='urn:ietf:params:xml:ns:xmpp-bind'><resource>%s</resource></bind></iq>`, xmlEscape(resource))
	if _, err := io.WriteString(conn, bindIQ); err != nil {
		return err
	}
	if _, err := readElement(br); err != nil {
		return err
	}

	from := user + "@" + domain + "/" + resource
	msg := fmt.Sprintf(`<message type='chat' to='%s' from='%s'><body>%s</body></message>`,
		xmlEscape(to), xmlEscape(from), xmlEscape(body))
	if _, err := io.WriteString(conn, msg); err != nil {
		return err
	}
	_, _ = io.WriteString(conn, `</stream:stream>`)
	return nil
}

func writeStreamOpen(w io.Writer, domain string) error {
	_, err := fmt.Fprintf(w, `<?xml version='1.0'?><stream:stream to='%s' xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams' version='1.0'>`, xmlEscape(domain))
	return err
}

func readUntilFeatures(br *bufio.Reader) (string, error) {
	var buf strings.Builder
	for {
		chunk, err := br.ReadString('>')
		if err != nil {
			return "", err
		}
		buf.WriteString(chunk)
		s := buf.String()
		if strings.Contains(s, "stream:features") || strings.Contains(s, "<features") {
			if strings.Contains(s, "</stream:features>") || strings.Contains(s, "</features>") {
				return s, nil
			}
		}
		if buf.Len() > 1<<20 {
			return "", fmt.Errorf("features overflow")
		}
	}
}

func readElement(br *bufio.Reader) (string, error) {
	var buf strings.Builder
	depth := 0
	started := false
	for {
		chunk, err := br.ReadString('>')
		if err != nil {
			return "", err
		}
		buf.WriteString(chunk)
		trimmed := strings.TrimSpace(chunk)
		if strings.HasPrefix(trimmed, "</") {
			depth--
		} else if strings.HasPrefix(trimmed, "<?") {
			// ignore
		} else if strings.HasPrefix(trimmed, "<") {
			started = true
			if !strings.HasSuffix(trimmed, "/>") && !strings.HasPrefix(trimmed, "<!") {
				depth++
			}
		}
		if started && depth <= 0 {
			return buf.String(), nil
		}
		if buf.Len() > 1<<20 {
			return "", fmt.Errorf("element overflow")
		}
	}
}

func splitJID(jid string) (user, domain string, err error) {
	jid = strings.TrimSpace(jid)
	if jid == "" || !strings.Contains(jid, "@") {
		return "", "", fmt.Errorf("invalid jid")
	}
	parts := strings.SplitN(jid, "@", 2)
	user = parts[0]
	domain = parts[1]
	if i := strings.Index(domain, "/"); i >= 0 {
		domain = domain[:i]
	}
	if user == "" || domain == "" {
		return "", "", fmt.Errorf("invalid jid")
	}
	return user, domain, nil
}

func xmlEscape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
